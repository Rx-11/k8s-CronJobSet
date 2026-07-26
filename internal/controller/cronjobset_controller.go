package controller

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/robfig/cron/v3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ref "k8s.io/client-go/tools/reference"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	batchv1alpha1 "github.com/vedant/cronjobset/api/v1alpha1"
)

const (
	// scheduledTimeAnnotation records the schedule time a child JobSet was
	// created for, so we can recover it without reparsing the name.
	scheduledTimeAnnotation = "batch.cronjobset.dev/scheduled-at"

	// jobOwnerKey is the field-index key used to look up child JobSets by owner.
	jobOwnerKey = ".metadata.controller"
)

// CronJobSetReconciler reconciles a CronJobSet object.
type CronJobSetReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder

	// Clock lets tests inject a fake time. Defaults to real time.
	Clock
}

// Clock is an interface over the subset of time.Now used by the reconciler,
// so tests can control the notion of "now".
type Clock interface {
	Now() time.Time
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

// +kubebuilder:rbac:groups=batch.cronjobset.dev,resources=cronjobsets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=batch.cronjobset.dev,resources=cronjobsets/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=batch.cronjobset.dev,resources=cronjobsets/finalizers,verbs=update
// +kubebuilder:rbac:groups=jobset.x-k8s.io,resources=jobsets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=jobset.x-k8s.io,resources=jobsets/status,verbs=get
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

// Reconcile is the core loop, adapted from the upstream CronJob controller but
// managing JobSets instead of Jobs.
func (r *CronJobSetReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	// 1. Load the CronJobSet.
	var cronJobSet batchv1alpha1.CronJobSet
	if err := r.Get(ctx, req.NamespacedName, &cronJobSet); err != nil {
		// Ignore not-found: the object was deleted and children are GC'd via
		// owner references.
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// 2. List all child JobSets owned by this CronJobSet.
	var childJobSets jobsetv1alpha2.JobSetList
	if err := r.List(ctx, &childJobSets, client.InNamespace(req.Namespace), client.MatchingFields{jobOwnerKey: req.Name}); err != nil {
		logger.Error(err, "unable to list child JobSets")
		return ctrl.Result{}, err
	}

	// 3. Classify children as active / successful / failed, tracking the most
	//    recent schedule time we observe.
	var activeJobSets, successfulJobSets, failedJobSets []*jobsetv1alpha2.JobSet
	var mostRecentTime *time.Time

	for i := range childJobSets.Items {
		js := &childJobSets.Items[i]
		switch finishedType, finished := jobSetFinished(js); {
		case !finished:
			activeJobSets = append(activeJobSets, js)
		case finishedType == jobsetv1alpha2.JobSetCompleted:
			successfulJobSets = append(successfulJobSets, js)
		case finishedType == jobsetv1alpha2.JobSetFailed:
			failedJobSets = append(failedJobSets, js)
		}

		if t := getScheduledTimeForJobSet(js); t != nil {
			if mostRecentTime == nil || mostRecentTime.Before(*t) {
				mostRecentTime = t
			}
		}
	}

	if mostRecentTime != nil {
		cronJobSet.Status.LastScheduleTime = &metav1.Time{Time: *mostRecentTime}
	} else {
		cronJobSet.Status.LastScheduleTime = nil
	}

	// Record the most recent successful completion time.
	for _, js := range successfulJobSets {
		if finishTime := jobSetFinishTime(js); finishTime != nil {
			if cronJobSet.Status.LastSuccessfulTime == nil || cronJobSet.Status.LastSuccessfulTime.Time.Before(*finishTime) {
				cronJobSet.Status.LastSuccessfulTime = &metav1.Time{Time: *finishTime}
			}
		}
	}

	// Rebuild the .status.active list from what is actually running.
	cronJobSet.Status.Active = nil
	for _, js := range activeJobSets {
		jobRef, err := ref.GetReference(r.Scheme, js)
		if err != nil {
			logger.Error(err, "unable to make reference to active JobSet", "jobset", js.Name)
			continue
		}
		cronJobSet.Status.Active = append(cronJobSet.Status.Active, *jobRef)
	}

	if err := r.Status().Update(ctx, &cronJobSet); err != nil {
		logger.Error(err, "unable to update CronJobSet status")
		return ctrl.Result{}, err
	}

	// 4. Garbage-collect old JobSets beyond the history limits.
	r.cleanupHistory(ctx, failedJobSets, cronJobSet.Spec.FailedJobSetsHistoryLimit)
	r.cleanupHistory(ctx, successfulJobSets, cronJobSet.Spec.SuccessfulJobSetsHistoryLimit)

	// 5. If suspended, do nothing further.
	if cronJobSet.Spec.Suspend != nil && *cronJobSet.Spec.Suspend {
		logger.V(1).Info("CronJobSet suspended, skipping")
		return ctrl.Result{}, nil
	}

	// 6. Work out the next scheduled run.
	missedRun, nextRun, err := getNextSchedule(&cronJobSet, r.now())
	if err != nil {
		// A bad schedule won't fix itself by requeueing; wait for a spec change.
		logger.Error(err, "unparseable schedule, not requeueing")
		return ctrl.Result{}, nil
	}

	// Always requeue for the next scheduled time, regardless of what we do now.
	scheduledResult := ctrl.Result{RequeueAfter: nextRun.Sub(r.now())}

	if missedRun.IsZero() {
		logger.V(1).Info("no upcoming scheduled time, sleeping until next", "next", nextRun)
		return scheduledResult, nil
	}

	// 7. Respect the starting deadline: skip runs missed by too long.
	tooLate := false
	if cronJobSet.Spec.StartingDeadlineSeconds != nil {
		tooLate = missedRun.Add(time.Duration(*cronJobSet.Spec.StartingDeadlineSeconds) * time.Second).Before(r.now())
	}
	if tooLate {
		logger.V(1).Info("missed starting deadline for run, skipping", "missedRun", missedRun)
		return scheduledResult, nil
	}

	// 8. Apply the concurrency policy.
	if cronJobSet.Spec.ConcurrencyPolicy == batchv1alpha1.ForbidConcurrent && len(activeJobSets) > 0 {
		logger.V(1).Info("concurrency policy Forbid and JobSets active, skipping", "active", len(activeJobSets))
		return scheduledResult, nil
	}
	if cronJobSet.Spec.ConcurrencyPolicy == batchv1alpha1.ReplaceConcurrent {
		for _, js := range activeJobSets {
			if err := r.Delete(ctx, js, client.PropagationPolicy(metav1.DeletePropagationBackground)); client.IgnoreNotFound(err) != nil {
				logger.Error(err, "unable to delete active JobSet for Replace policy", "jobset", js.Name)
				return ctrl.Result{}, err
			}
		}
	}

	// 9. Build and create the new JobSet for this scheduled time.
	newJobSet, err := r.constructJobSetForCronJobSet(&cronJobSet, missedRun)
	if err != nil {
		logger.Error(err, "unable to construct JobSet from template")
		// Requeue only when the template changes.
		return scheduledResult, nil
	}
	if err := r.Create(ctx, newJobSet); err != nil {
		if apierrors.IsAlreadyExists(err) {
			// A JobSet for this schedule time already exists — idempotent, fine.
			logger.V(1).Info("JobSet for this schedule already exists", "jobset", newJobSet.Name)
			return scheduledResult, nil
		}
		logger.Error(err, "unable to create JobSet for CronJobSet", "jobset", newJobSet.Name)
		return ctrl.Result{}, err
	}
	logger.V(1).Info("created JobSet for scheduled run", "jobset", newJobSet.Name, "scheduledTime", missedRun)
	r.Recorder.Eventf(&cronJobSet, corev1.EventTypeNormal, "SuccessfulCreate", "Created JobSet %s", newJobSet.Name)

	return scheduledResult, nil
}

// now returns the current time via the injected clock (real time by default).
func (r *CronJobSetReconciler) now() time.Time {
	if r.Clock == nil {
		return realClock{}.Now()
	}
	return r.Clock.Now()
}

// cleanupHistory deletes the oldest finished JobSets beyond the given limit.
func (r *CronJobSetReconciler) cleanupHistory(ctx context.Context, jobSets []*jobsetv1alpha2.JobSet, limit *int32) {
	if limit == nil {
		return
	}
	logger := log.FromContext(ctx)

	// Sort oldest-first by finish time so we delete the oldest.
	sort.Slice(jobSets, func(i, j int) bool {
		ti, tj := jobSetFinishTime(jobSets[i]), jobSetFinishTime(jobSets[j])
		if ti == nil {
			return tj != nil
		}
		if tj == nil {
			return false
		}
		return ti.Before(*tj)
	})

	for i := 0; i < len(jobSets)-int(*limit); i++ {
		if err := r.Delete(ctx, jobSets[i], client.PropagationPolicy(metav1.DeletePropagationBackground)); client.IgnoreNotFound(err) != nil {
			logger.Error(err, "unable to delete old JobSet", "jobset", jobSets[i].Name)
		} else {
			logger.V(1).Info("deleted old JobSet", "jobset", jobSets[i].Name)
		}
	}
}

// constructJobSetForCronJobSet instantiates a JobSet from the template for a
// given scheduled time, with a deterministic name and an owner reference.
func (r *CronJobSetReconciler) constructJobSetForCronJobSet(cronJobSet *batchv1alpha1.CronJobSet, scheduledTime time.Time) (*jobsetv1alpha2.JobSet, error) {
	// Deterministic name derived from the schedule's unix timestamp: two
	// reconciles for the same scheduled time produce the same name, so the
	// Create is idempotent.
	name := fmt.Sprintf("%s-%d", cronJobSet.Name, scheduledTime.Unix())

	jobSet := &jobsetv1alpha2.JobSet{
		ObjectMeta: metav1.ObjectMeta{
			Labels:      make(map[string]string),
			Annotations: make(map[string]string),
			Name:        name,
			Namespace:   cronJobSet.Namespace,
		},
		Spec: *cronJobSet.Spec.JobSetTemplate.Spec.DeepCopy(),
	}

	// Carry over template metadata.
	for k, v := range cronJobSet.Spec.JobSetTemplate.Annotations {
		jobSet.Annotations[k] = v
	}
	jobSet.Annotations[scheduledTimeAnnotation] = scheduledTime.Format(time.RFC3339)
	for k, v := range cronJobSet.Spec.JobSetTemplate.Labels {
		jobSet.Labels[k] = v
	}

	if err := ctrl.SetControllerReference(cronJobSet, jobSet, r.Scheme); err != nil {
		return nil, err
	}
	return jobSet, nil
}

// getNextSchedule returns the most recent missed run time (zero if none is due)
// and the next scheduled time after now.
func getNextSchedule(cronJobSet *batchv1alpha1.CronJobSet, now time.Time) (lastMissed time.Time, next time.Time, err error) {
	sched, err := cron.ParseStandard(cronJobSet.Spec.Schedule)
	if err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("unparseable schedule %q: %w", cronJobSet.Spec.Schedule, err)
	}

	// Determine the earliest time to start scanning from.
	var earliestTime time.Time
	if cronJobSet.Status.LastScheduleTime != nil {
		earliestTime = cronJobSet.Status.LastScheduleTime.Time
	} else {
		earliestTime = cronJobSet.ObjectMeta.CreationTimestamp.Time
	}
	if cronJobSet.Spec.StartingDeadlineSeconds != nil {
		schedulingDeadline := now.Add(-time.Second * time.Duration(*cronJobSet.Spec.StartingDeadlineSeconds))
		if schedulingDeadline.After(earliestTime) {
			earliestTime = schedulingDeadline
		}
	}
	if earliestTime.After(now) {
		return time.Time{}, sched.Next(now), nil
	}

	// Walk missed schedules; keep the most recent one. Bail out if there are
	// too many (a badly-behaved clock or a long controller outage) to avoid
	// spinning forever.
	starts := 0
	for t := sched.Next(earliestTime); !t.After(now); t = sched.Next(t) {
		lastMissed = t
		starts++
		if starts > 100 {
			return time.Time{}, time.Time{}, fmt.Errorf("too many missed start times (>100); check clock skew or a paused controller against schedule %q", cronJobSet.Spec.Schedule)
		}
	}
	return lastMissed, sched.Next(now), nil
}

// jobSetFinished reports whether a JobSet has reached a terminal condition.
func jobSetFinished(js *jobsetv1alpha2.JobSet) (jobsetv1alpha2.JobSetConditionType, bool) {
	for _, c := range js.Status.Conditions {
		if (c.Type == string(jobsetv1alpha2.JobSetCompleted) || c.Type == string(jobsetv1alpha2.JobSetFailed)) && c.Status == metav1.ConditionTrue {
			return jobsetv1alpha2.JobSetConditionType(c.Type), true
		}
	}
	return "", false
}

// jobSetFinishTime returns the transition time of a JobSet's terminal condition.
func jobSetFinishTime(js *jobsetv1alpha2.JobSet) *time.Time {
	for _, c := range js.Status.Conditions {
		if (c.Type == string(jobsetv1alpha2.JobSetCompleted) || c.Type == string(jobsetv1alpha2.JobSetFailed)) && c.Status == metav1.ConditionTrue {
			t := c.LastTransitionTime.Time
			return &t
		}
	}
	return nil
}

// getScheduledTimeForJobSet parses the schedule-time annotation off a child.
func getScheduledTimeForJobSet(js *jobsetv1alpha2.JobSet) *time.Time {
	raw, ok := js.Annotations[scheduledTimeAnnotation]
	if !ok {
		return nil
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return nil
	}
	return &t
}

// SetupWithManager registers the controller and the owner index.
func (r *CronJobSetReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Clock == nil {
		r.Clock = realClock{}
	}

	// Index child JobSets by their controlling CronJobSet for fast lookup.
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &jobsetv1alpha2.JobSet{}, jobOwnerKey, func(rawObj client.Object) []string {
		js := rawObj.(*jobsetv1alpha2.JobSet)
		owner := metav1.GetControllerOf(js)
		if owner == nil {
			return nil
		}
		if owner.APIVersion != batchv1alpha1.GroupVersion.String() || owner.Kind != "CronJobSet" {
			return nil
		}
		return []string{owner.Name}
	}); err != nil {
		return err
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&batchv1alpha1.CronJobSet{}).
		Owns(&jobsetv1alpha2.JobSet{}).
		Complete(r)
}
