from risk_engine import calculate_risk

test_data = {
    "drowsiness": True,
    "phone_usage": True,
    "distraction": False,
    "speed": 95,
    "acceleration": 2,
    "harsh_braking": False,
    "pedestrian_detected": True
}

result = calculate_risk(test_data)

print("PREVISTA Risk Assessment")
print("------------------------")
print(result)