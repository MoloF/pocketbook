// Package measuretest builds the samples and the outcomes of a healthy soak
// run of five minutes: the profile with the budgets of the plan, a sample
// every 5 s of every process, and what each service came to.
//
// It holds fixtures and nothing else. A test changes the one number it is
// about and leaves the rest healthy, so that the verdict, the report and the
// measures are all judged against the same run.
package measuretest
