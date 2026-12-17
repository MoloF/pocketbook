// Package canary searches what a soak run left behind for its players'
// personal data. Every player the run signs up carries a fresh token in its
// name, email and document; once the services have stopped, the canary looks
// for the token, as it is and in hex and base64, in the services' logs, the
// Collector's spans, every Kafka message and every row of the stand's
// databases and Keycloak's. A hit fails the run's pii_canary_hits budget.
//
// The canary never prints, logs or writes the token, and changes nothing it
// reads.
//
// Step 3 of a soak run (MEC-PII).
package canary
