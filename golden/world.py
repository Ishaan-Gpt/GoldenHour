"""The synthetic world: Bengaluru waypoints, riders, ambulance bases and trauma centres.

All of this is SIMULATED. Rider names are invented. Hospitals are labelled "(sample)":
they are placed near real areas so distances are realistic, but they are not real
hospitals and nothing here contacts a real service.
"""
from __future__ import annotations

PLACES = {
    "MG Road": (12.9756, 77.6050),
    "Koramangala": (12.9352, 77.6245),
    "Indiranagar": (12.9784, 77.6408),
    "HSR Layout": (12.9116, 77.6474),
    "Jayanagar": (12.9250, 77.5938),
    "Hebbal": (13.0358, 77.5970),
    "Whitefield": (12.9698, 77.7500),
    "Electronic City": (12.8452, 77.6602),
    "Marathahalli": (12.9569, 77.7011),
    "Silk Board": (12.9177, 77.6238),
    "Yeshwanthpur": (13.0285, 77.5409),
    "Majestic": (12.9767, 77.5713),
    "Bellandur": (12.9260, 77.6762),
    "BTM Layout": (12.9166, 77.6101),
    "Malleshwaram": (13.0035, 77.5710),
    "Banashankari": (12.9255, 77.5468),
}

ROUTES = [
    ["Koramangala", "Silk Board", "HSR Layout", "Bellandur", "Koramangala"],
    ["MG Road", "Indiranagar", "Marathahalli", "Whitefield", "MG Road"],
    ["Majestic", "Malleshwaram", "Yeshwanthpur", "Hebbal", "Majestic"],
    ["Jayanagar", "BTM Layout", "Silk Board", "Electronic City", "Jayanagar"],
    ["Banashankari", "Jayanagar", "Koramangala", "MG Road", "Banashankari"],
    ["Indiranagar", "Koramangala", "HSR Layout", "Marathahalli", "Indiranagar"],
]

RIDER_NAMES = [
    "Arjun", "Meera", "Ravi", "Fathima", "Kiran", "Suresh", "Divya", "Imran", "Lakshmi", "Naveen",
    "Pooja", "Rahul", "Sneha", "Tanvir", "Usha", "Vikram", "Asha", "Bhavesh", "Chitra", "Deepak",
    "Esther", "Farhan", "Gowri", "Harish",
]

AMBULANCE_BASES = {
    "AMB-01": "Jayanagar",
    "AMB-02": "Indiranagar",
    "AMB-03": "Hebbal",
    "AMB-04": "Whitefield",
    "AMB-05": "Electronic City",
    "AMB-06": "Majestic",
}

HOSPITALS = [
    {"hospital_id": "H-CITY", "name": "City Trauma Centre (sample)", "near": "Majestic", "trauma_level": 1, "beds": 3},
    {"hospital_id": "H-SOUTH", "name": "South Trauma Centre (sample)", "near": "Jayanagar", "trauma_level": 1, "beds": 2},
    {"hospital_id": "H-NORTH", "name": "North Emergency (sample)", "near": "Hebbal", "trauma_level": 2, "beds": 2},
    {"hospital_id": "H-EAST", "name": "East Emergency (sample)", "near": "Marathahalli", "trauma_level": 2, "beds": 2},
    {"hospital_id": "H-HSR", "name": "HSR Emergency (sample)", "near": "HSR Layout", "trauma_level": 2, "beds": 2},
]

# What each scenario is, and whether the rider truly needs help (the ground truth the
# dashboard scores the pipeline against).
SCENARIOS = {
    "crash": True,          # high-g impact, bike down, rider stays down
    "crash_silent": True,   # impact, then the device dies (no more telemetry)
    "slide": True,          # low-side slide: little g, bike goes down, speed to zero
    "fall_ok": False,       # rider drops the bike at low speed and taps "I'm OK"
    "pothole": False,       # big g spike, rider keeps riding
    "speed_breaker": False, # moderate g and braking, rider keeps riding
    "parked_drop": False,   # parked bike knocked over, ignition off
}

SCENARIO_WEIGHTS = {
    "pothole": 30, "speed_breaker": 20, "parked_drop": 8, "fall_ok": 8,
    "crash": 18, "crash_silent": 6, "slide": 10,
}
