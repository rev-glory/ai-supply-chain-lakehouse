from datetime import datetime


# Helper function for time
def parse_ts(s):
    return datetime.fromisoformat(s)
    # return datetime.fromisoformat(s.replace("Z", "+00:00"))