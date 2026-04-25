import json
import csv
import os

base_input_dir = './data'
output_dir = './processed_data'
os.makedirs(output_dir, exist_ok=True)

deliveries_file = os.path.join(output_dir, 'all_deliveries.csv')
players_file = os.path.join(output_dir, 'match_players.csv')

headers = [
    'match_format', 'match_id', 'city', 'date', 'team1', 'team2', 
    'inning_no', 'batting_team', 'over', 'ball', 
    'batter', 'bowler', 'non_striker', 
    'batter_runs', 'extra_runs', 'total_runs', 
    'bowler_runs', 'is_valid_ball',
    'is_wicket', 'wicket_kind', 'player_out'
]
p_headers = ['match_id', 'match_format', 'player']

print("⏳ Running Dynamic Extraction...")

with open(deliveries_file, 'w', newline='', encoding='utf-8') as f_del,     open(players_file, 'w', newline='', encoding='utf-8') as f_play:
    d_writer = csv.DictWriter(f_del, fieldnames=headers)
    p_writer = csv.DictWriter(f_play, fieldnames=p_headers)
    d_writer.writeheader()
    p_writer.writeheader()
    
    for folder in os.listdir(base_input_dir):
        folder_path = os.path.join(base_input_dir, folder)
        if not os.path.isdir(folder_path): continue
        print(f"📂 Processing folder: {folder}...")
        for filename in os.listdir(folder_path):
            if not filename.endswith('.json'): continue
            match_id = filename.split('.')[0]
            try:
                with open(os.path.join(folder_path, filename), 'r', encoding='utf-8') as f:
                    data = json.load(f)
                info = data.get('info', {})
                
                fmt_lower = folder.lower()
                if 'ipl' in fmt_lower: match_format = 'IPL'
                elif 't20' in fmt_lower: match_format = 'T20'
                elif 'odi' in fmt_lower: match_format = 'ODI'
                elif 'test' in fmt_lower: match_format = 'Test'
                else: match_format = info.get('match_type', 'Unknown')
                for team, roster in info.get('players', {}).items():
                    for player in roster:
                        p_writer.writerow({'match_id': match_id, 'match_format': match_format, 'player': player})
                city = info.get('city', 'Unknown')
                date = info.get('dates', ['Unknown'])[0]
                teams = info.get('teams', ['Unknown', 'Unknown'])
                team1 = teams[0] if len(teams) > 0 else 'Unknown'
                team2 = teams[1] if len(teams) > 1 else 'Unknown'
                for inning_idx, inning in enumerate(data.get('innings', [])):
                    batting_team = inning.get('team', 'Unknown')
                    for over_data in inning.get('overs', []):
                        over_no = over_data.get('over')
                        for ball_idx, delivery in enumerate(over_data.get('deliveries', [])):
                            runs = delivery.get('runs', {})
                            wickets = delivery.get('wickets', [])
                            extras = delivery.get('extras', {})
                            wides = extras.get('wides', 0)
                            noballs = extras.get('noballs', 0)
                            batter_runs = runs.get('batter', 0)
                            bowler_runs = batter_runs + wides + noballs
                            is_valid_ball = 0 if (wides > 0 or noballs > 0) else 1
                            d_writer.writerow({
                                'match_format': match_format, 'match_id': match_id, 'city': city, 'date': date,
                                'team1': team1, 'team2': team2,
                                'inning_no': inning_idx + 1, 'batting_team': batting_team, 'over': over_no, 'ball': ball_idx + 1,
                                'batter': delivery.get('batter'), 'bowler': delivery.get('bowler'), 'non_striker': delivery.get('non_striker'),
                                'batter_runs': batter_runs, 'extra_runs': runs.get('extras', 0), 'total_runs': runs.get('total', 0),
                                'bowler_runs': bowler_runs, 'is_valid_ball': is_valid_ball,
                                'is_wicket': 1 if wickets else 0,
                                'wicket_kind': wickets[0].get('kind') if wickets else 'None',
                                'player_out': wickets[0].get('player_out') if wickets else 'None'
                            })
            except Exception as e:
                pass
print("✅ Extraction Complete! CSVs are fully loaded.")