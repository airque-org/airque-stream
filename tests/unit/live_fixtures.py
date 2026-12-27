"""Hand-written fake responses. NOT real data: every address, callsign and registration is invented."""
import json

HEX, CALLSIGN, REGISTRATION = "00aa11", "TST101", "ZZ-TEST"
NOW = 1_800_000_000.0      # the fake clock starts here


class Clock:
    """A clock that only moves when somebody sleeps."""

    def __init__(self):
        self.now = NOW

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


def aircraft(hex=HEX, seen_pos=0.5, **changes):
    entry = {"hex": hex, "flight": f"{CALLSIGN}  ", "r": REGISTRATION, "t": "A320", "category": "A3",
             "lat": 50.03, "lon": 8.55, "seen_pos": seen_pos, "alt_baro": 3000, "alt_geom": 3300, "gs": 150.0,
             "track": 249.0, "true_heading": 200.0, "baro_rate": -700, "type": "adsb_icao"}
    entry.update(changes)
    return {name: value for name, value in entry.items() if value is not None}


def body(now_s, *entries) -> bytes:
    return json.dumps({"ac": list(entries), "now": round(now_s * 1000), "total": len(entries)}).encode()


class Feed:
    """A fake transport. Each call takes the next answer; the last one repeats.

    An answer is a list of aircraft, an (status, headers) pair, raw bytes, or an exception.
    """

    def __init__(self, clock, *answers, skew_s=0.0):
        self.clock, self.answers, self.skew_s, self.calls = clock, list(answers), skew_s, []

    def __call__(self, url, headers, timeout):
        self.calls.append((self.clock(), url, headers))
        answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(answer, BaseException):
            raise answer
        if isinstance(answer, tuple):
            return answer[0], answer[1], b"secret response text"
        if isinstance(answer, bytes):
            return 200, {}, answer
        return 200, {}, body(self.clock() + self.skew_s, *answer)
