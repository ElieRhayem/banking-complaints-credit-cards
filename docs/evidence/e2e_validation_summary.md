# End-to-End Validation Evidence

**Validation date:** November 20, 2026

**Test command:** `python tests/run_e2e_validation.py`

**Result:** `AUTOMATED_E2E_VALIDATION_SUCCESS`

## Verified Results

| Metric                           | Result |
| -------------------------------- | -----: |
| Source records                   |      6 |
| Curated records                  |      3 |
| Rejected records                 |      2 |
| Duplicate records                |      1 |
| Analytical aggregate collections |      6 |
| Idempotent replay                |   PASS |
| Dashboard query validation       |   PASS |

## Test Scope

The automated test verified:

1. Synthetic input integrity and checksums.
2. Apache Spark processing and quality reconciliation.
3. MongoDB integration using the isolated `credit_cards_e2e_test` database.
4. Rebuilding and reconciling all six aggregate collections.
5. Idempotent replay without duplicate inserts or unnecessary updates.
6. Dashboard query validation.

The Streamlit user interface was separately checked through six manual smoke-test checks, all of which passed.

## Additional Validation

The complete automated project validation suite was executed on November 20, 2026.

**Result:** 11/11 validation groups passed.

Completion marker: `PROJECT_VALIDATION_SUCCESS`.

Production MongoDB complaint count at validation: **542,213**.

## Conclusion

The automated end-to-end validation passed. The synthetic processing and serving workflow reconciled correctly, and repeated processing did not inflate complaint counts.
