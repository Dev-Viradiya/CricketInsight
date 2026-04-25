import json
import os

data_dir = './data'

json_files = [f for f in os.listdir(data_dir) if f.endswith('.json')]

if not json_files:
    print("Error: No JSON files found. Did you extract the zip into the 'data' folder?")
    exit()

first_match_file = os.path.join(data_dir, json_files[0])
print(f"Analyzing file: {json_files[0]}\n")

with open(first_match_file, 'r') as file:
    match_data = json.load(file)

info = match_data.get('info', {})
teams = info.get('teams', ['Unknown', 'Unknown'])
city = info.get('city', 'Unknown City')
match_date = info.get('dates', ['Unknown Date'])[0]
innings_count = len(match_data.get('innings', []))

print("--- Match Metadata ---")
print(f"Teams:   {teams[0]} vs {teams[1]}")
print(f"City:    {city}")
print(f"Date:    {match_date}")
print(f"Innings: {innings_count} recorded")

print("\n--- Data Structure (Keys) ---")
print(f"Top-level keys in this file: {list(match_data.keys())}")