#!/usr/bin/env python3
"""Verify that every expected broker integration test actually passed."""

import argparse
import sys
from pathlib import Path
from xml.etree import ElementTree


EXPECTED_TESTS = {
    "activemq.ActiveMqBrokerTest": 3,
    "activemq.ActiveMqBrokerFailureTest": 1,
    "rabbitmq.RabbitMqBrokerTest": 2,
    "rabbitmq.RabbitMqBrokerFailureTest": 1,
    "kafka.KafkaBrokerTest": 3,
    "kafka.KafkaBrokerMultiConsumerTest": 1,
}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reports", type=Path, nargs="?", default=Path("target/surefire-reports"))
    args = parser.parse_args()

    problems = []
    passed = 0
    for name, expected in EXPECTED_TESTS.items():
        report = args.reports / f"TEST-com.vitalii.multibroker.broker.{name}.xml"
        try:
            results = ElementTree.parse(report).getroot()
            tests, skipped, failures, errors = (
                int(results.attrib[field]) for field in ("tests", "skipped", "failures", "errors")
            )
        except (OSError, ElementTree.ParseError, KeyError, ValueError) as error:
            problems.append(f"{name}: cannot read report ({error})")
            continue

        print(f"{name}: tests={tests}, skipped={skipped}, failures={failures}, errors={errors}")
        if tests != expected or skipped or failures or errors:
            problems.append(f"{name}: expected {expected} passing tests with zero skips, failures and errors")
        else:
            passed += tests

    if problems:
        for problem in problems:
            print(problem, file=sys.stderr)
        return 1

    print(f"All {passed} broker integration tests passed without skips.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
