
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

CHECKS = [
    (
        "Quality gate unit tests",
        [
            sys.executable, "-m", "unittest",
            "discover", "-s", "tests",
            "-p", "test_quality_gate.py", "-v"
        ],
    ),

    (
        "Incremental collector tests",
        [
            sys.executable, "-m", "unittest",
            "discover", "-s", "tests",
            "-p", "test_incremental_collector.py", "-v"
        ],
    ),

    (
        "Incremental count completeness tests",
        [
            sys.executable, "-m", "unittest",
            "discover", "-s", "tests",
            "-p", "test_incremental_count_completeness.py", "-v"
        ],
    ),

    (
        "Incremental MongoDB merge tests",
        [
            sys.executable, "-m", "unittest",
            "discover", "-s", "tests",
            "-p", "test_incremental_merge.py", "-v"
        ],
    ),

    (
        "Processed-data validation",
        [sys.executable, "tests/validate_processed.py"],
    ),
    (
        "MongoDB validation",
        [sys.executable, "tests/validate_mongodb.py"],
    ),
    (
        "Dashboard validation",
        [sys.executable, "tests/validate_dashboard.py"],
    ),
    (
        "Spark transformation tests",
        [
            "docker", "compose", "exec", "-T",
            "spark", "bash",
            "/workspace/tests/run_spark_tests.sh",
        ],
    ),


    (
        "Incremental idempotency tests",
        [
            sys.executable, "-m", "unittest",
            "discover", "-s", "tests",
            "-p", "test_incremental_idempotency.py", "-v"
        ],
    ),
    (
        "Watermark recovery tests",
        [
            sys.executable, "-m", "unittest",
            "discover", "-s", "tests",
            "-p", "test_watermark_recovery.py", "-v"
        ],
    ),
    (
        "Pipeline lock tests",
        [
            sys.executable, "-m", "unittest",
            "discover", "-s", "tests",
            "-p", "test_pipeline_lock.py", "-v"
        ],
    ),
]

def main():
    started = datetime.now(timezone.utc)
    results = []

    print("=== COMPLETE PROJECT VALIDATION ===", flush=True)

    for name, command in CHECKS:
        print(f"\n=== {name} ===", flush=True)

        try:
            result = subprocess.run(
                command,
                cwd=ROOT,
                check=False,
            )
            passed = result.returncode == 0
        except OSError as exc:
            print(f"Execution error: {exc}", flush=True)
            passed = False

        results.append((name, passed))

        print(
            f"{name}: {'PASS' if passed else 'FAIL'}",
            flush=True,
        )

    print("\n=== VALIDATION SUMMARY ===")

    for name, passed in results:
        print(f"{name}: {'PASS' if passed else 'FAIL'}")

    passed_count = sum(passed for _, passed in results)

    print(f"\nPassed: {passed_count}/{len(results)}")
    print(
        "Started UTC:",
        started.isoformat()
    )
    print(
        "Finished UTC:",
        datetime.now(timezone.utc).isoformat()
    )

    if passed_count != len(results):
        print("\nPROJECT_VALIDATION_FAILED")
        sys.exit(1)

    print("\nPROJECT_VALIDATION_SUCCESS")


if __name__ == "__main__":
    main()
