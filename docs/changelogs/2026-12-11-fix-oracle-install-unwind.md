# Preserve the Oracle installation rollback boundary

The historical execution stage collects one changeset per block while retaining
the execution cache and the final state of the batch. Unwinding to the parent
of the activation block removes the Receiver and restores the prior Oracle code,
task and callback state. Regression coverage also re-executes the same range.

Oracle installation chainspec inputs must fit the Oracle progress API's
nonzero 64-bit source ID. Parser coverage accepts the maximum and rejects the
next value.
