"""Trusted local-only operator utility; do not distribute the signer or its key."""
import argparse
from api.auth import issue_lab_token, load_key
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("subject",choices=["analyst-north","analyst-south","retail-manager","edap-monitor"])
    print(issue_lab_token(p.parse_args().subject,load_key()))
