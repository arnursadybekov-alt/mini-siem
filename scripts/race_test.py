"""20 analysts claim the same incident at once: exactly one must win (200), the rest get 409."""
import json, sys, urllib.error, urllib.request
from concurrent.futures import ThreadPoolExecutor

incident_id = int(sys.argv[1]) if len(sys.argv) > 1 else 1


def claim(n):
    req = urllib.request.Request(
        f"http://localhost:8001/incidents/{incident_id}/claim",
        data=json.dumps({"analyst": f"analyst{n}"}).encode(),
        headers={"Content-Type": "application/json"}, method="POST")
    try:
        return urllib.request.urlopen(req).status
    except urllib.error.HTTPError as e:
        return e.code


with ThreadPoolExecutor(20) as ex:
    codes = list(ex.map(claim, range(20)))
print("200:", codes.count(200), " 409:", codes.count(409), " other:", len(codes) - codes.count(200) - codes.count(409))
