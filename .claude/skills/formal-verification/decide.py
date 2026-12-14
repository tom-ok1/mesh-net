"""Choose a verification method from the reviewed protocol facts."""

import argparse

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--interaction", choices=["order", "retry", "time", "failure", "none", "unknown"])
parser.add_argument("--gap", choices=["uncovered", "covered", "unknown"])
parser.add_argument("--property", choices=["independent", "missing", "unknown"])
parser.add_argument("--domain", choices=["bounded", "unbounded", "unknown"])
parser.add_argument("--observation", choices=["public", "unavailable", "unknown"])
args = parser.parse_args()

if args.interaction == "none" or args.gap == "covered":
    print("DIRECT")
elif args.property == "missing" or args.domain == "unbounded":
    print("DIRECT")
elif any(value in (None, "unknown") for value in vars(args).values()):
    print("CLARIFY")
elif args.observation == "public":
    print("MODEL_AND_REPLAY")
else:
    print("MODEL_ONLY")
