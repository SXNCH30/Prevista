def calculate_risk(data):
    score = 0
    reasons = []

    # Driver behaviour
    if data.get("drowsiness"):
        score += 35
        reasons.append("Driver drowsiness")

    if data.get("phone_usage"):
        score += 25
        reasons.append("Phone usage")

    if data.get("distraction"):
        score += 15
        reasons.append("Driver distraction")

    # Vehicle telemetry
    speed = float(data.get("speed", 0))
    acceleration = float(data.get("acceleration", 0))

    if speed > 80:
        score += 20
        reasons.append("High speed")

    if acceleration > 3:
        score += 15
        reasons.append("Sudden acceleration")

    if data.get("harsh_braking"):
        score += 20
        reasons.append("Harsh braking")

    # Road conditions
    if data.get("pedestrian_detected"):
        score += 15
        reasons.append("Pedestrian detected ahead")

    score = min(score, 100)

    if score >= 60:
        level = "HIGH"
    elif score >= 30:
        level = "MEDIUM"
    else:
        level = "LOW"

    return {
        "risk_score": score,
        "risk_level": level,
        "reasons": reasons
    }