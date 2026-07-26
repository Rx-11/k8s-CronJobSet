package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
)

// ConcurrencyPolicy describes how concurrent executions of a JobSet are handled
// when a new one is due while a previous run is still active.
// +kubebuilder:validation:Enum=Allow;Forbid;Replace
type ConcurrencyPolicy string

const (
	// AllowConcurrent allows CronJobSets to run concurrently.
	AllowConcurrent ConcurrencyPolicy = "Allow"

	// ForbidConcurrent forbids concurrent runs, skipping the next run if the
	// previous one has not finished yet.
	ForbidConcurrent ConcurrencyPolicy = "Forbid"

	// ReplaceConcurrent cancels the currently running JobSet and replaces it
	// with a new one.
	ReplaceConcurrent ConcurrencyPolicy = "Replace"
)

// JobSetTemplateSpec describes the JobSet that will be created when executing a
// CronJobSet.
type JobSetTemplateSpec struct {
	// Standard object's metadata of the JobSets created from this template.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Specification of the desired behavior of the JobSet.
	// +optional
	Spec jobsetv1alpha2.JobSetSpec `json:"spec,omitempty"`
}

// CronJobSetSpec defines the desired state of CronJobSet.
type CronJobSetSpec struct {
	// The schedule in Cron format, see https://en.wikipedia.org/wiki/Cron.
	// +kubebuilder:validation:MinLength=0
	Schedule string `json:"schedule"`

	// The time zone name for the given schedule, see
	// https://en.wikipedia.org/wiki/List_of_tz_database_time_zones. If not
	// specified, this will default to the time zone of the controller process.
	// +optional
	TimeZone *string `json:"timeZone,omitempty"`

	// Optional deadline in seconds for starting the JobSet if it misses its
	// scheduled time for any reason. Missed runs beyond this deadline are
	// counted as failed ones.
	// +optional
	// +kubebuilder:validation:Minimum=0
	StartingDeadlineSeconds *int64 `json:"startingDeadlineSeconds,omitempty"`

	// Specifies how to treat concurrent executions of a JobSet.
	// Valid values are:
	// - "Allow" (default): allows CronJobSets to run concurrently;
	// - "Forbid": forbids concurrent runs, skipping next run if previous run
	//   hasn't finished yet;
	// - "Replace": cancels currently running JobSet and replaces it with a new one.
	// +optional
	// +kubebuilder:default=Allow
	ConcurrencyPolicy ConcurrencyPolicy `json:"concurrencyPolicy,omitempty"`

	// This flag tells the controller to suspend subsequent executions, it does
	// not apply to already started executions. Defaults to false.
	// +optional
	Suspend *bool `json:"suspend,omitempty"`

	// Specifies the JobSet that will be created when executing a CronJobSet.
	JobSetTemplate JobSetTemplateSpec `json:"jobSetTemplate"`

	// The number of successful finished JobSets to retain. Value must be a
	// non-negative integer. Defaults to 3.
	// +optional
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=0
	SuccessfulJobSetsHistoryLimit *int32 `json:"successfulJobSetsHistoryLimit,omitempty"`

	// The number of failed finished JobSets to retain. Value must be a
	// non-negative integer. Defaults to 1.
	// +optional
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	FailedJobSetsHistoryLimit *int32 `json:"failedJobSetsHistoryLimit,omitempty"`
}

// CronJobSetStatus defines the observed state of CronJobSet.
type CronJobSetStatus struct {
	// A list of pointers to currently running JobSets.
	// +optional
	// +listType=atomic
	Active []corev1.ObjectReference `json:"active,omitempty"`

	// Information when was the last time the JobSet was successfully scheduled.
	// +optional
	LastScheduleTime *metav1.Time `json:"lastScheduleTime,omitempty"`

	// Information when was the last time the JobSet successfully completed.
	// +optional
	LastSuccessfulTime *metav1.Time `json:"lastSuccessfulTime,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=cjs
// +kubebuilder:printcolumn:name="Schedule",type="string",JSONPath=".spec.schedule"
// +kubebuilder:printcolumn:name="Suspend",type="boolean",JSONPath=".spec.suspend"
// +kubebuilder:printcolumn:name="Active",type="integer",JSONPath=".status.active"
// +kubebuilder:printcolumn:name="Last Schedule",type="date",JSONPath=".status.lastScheduleTime"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// CronJobSet runs a JobSet on a repeating schedule, mirroring the way the
// built-in CronJob resource wraps a Job.
type CronJobSet struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   CronJobSetSpec   `json:"spec,omitempty"`
	Status CronJobSetStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// CronJobSetList contains a list of CronJobSet.
type CronJobSetList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []CronJobSet `json:"items"`
}

func init() {
	SchemeBuilder.Register(&CronJobSet{}, &CronJobSetList{})
}
