from flask import Flask, jsonify, request
from flask_cors import CORS
import os
import json

app = Flask(__name__)
CORS(app)

BASE_DIR = os.path.dirname(os.path.abspath(__name__))
DATA_DIR = os.path.join(BASE_DIR, 'backend_data')

def read_spark_json(folder_name):
    folder_path = os.path.join(DATA_DIR, folder_name)
    if not os.path.exists(folder_path):
        return []

    for filename in os.listdir(folder_path):
        if filename.startswith('part-') and filename.endswith('.json'):
            file_path = os.path.join(folder_path, filename)
            parsed_data = []
            with open(file_path, 'r', encoding='utf-8') as f:
                for line in f:
                    parsed_data.append(json.loads(line.strip()))
            return parsed_data
            
    return []

@app.route('/api/format-batters', methods=['GET'])
def get_format_batters():
    requested_format = request.args.get('format', 'Test')
    all_data = read_spark_json('format_batters')
    filtered = [row for row in all_data if row.get('match_format') == requested_format]
    filtered.sort(key=lambda x: x.get('total_runs', 0), reverse=True)
    return jsonify(filtered[:20])

@app.route('/api/format-bowlers', methods=['GET'])
def get_format_bowlers():
    requested_format = request.args.get('format', 'Test')
    all_data = read_spark_json('format_bowlers')
    filtered = [row for row in all_data if row.get('match_format') == requested_format]
    filtered.sort(key=lambda x: x.get('total_wickets', 0), reverse=True)
    return jsonify(filtered[:20])

@app.route('/api/format-strike-rates', methods=['GET'])
def get_format_strike_rates():
    requested_format = request.args.get('format', 'Test')
    all_data = read_spark_json('format_strike_rates')
    filtered = [row for row in all_data if row.get('match_format') == requested_format]
    filtered.sort(key=lambda x: x.get('strike_rate', 0), reverse=True)
    return jsonify(filtered[:20])


@app.route('/api/all-players', methods=['GET'])
def get_all_players():
    print("Fetching list of all unique players...")
    all_data = read_spark_json('player_format_stats')
    
    unique_players = {row.get('batter') for row in all_data if row.get('batter')}
    
    sorted_players = sorted(list(unique_players))
    return jsonify(sorted_players)

@app.route('/api/player-stats', methods=['GET'])
def get_player_stats():
    player_name = request.args.get('player', 'V Kohli')
    print(f"Fetching cross-format stats for: {player_name}")
    
    all_data = read_spark_json('player_format_stats')
    
    player_data = [row for row in all_data if str(row.get('batter')).lower() == player_name.lower()]
    
    return jsonify(player_data)


def apply_format_filter(data_list, fmt):
    if fmt and fmt != 'All':
        return [row for row in data_list if row.get('match_format') == fmt]
    return data_list

@app.route('/api/matchups', methods=['GET'])
def get_matchups():
    batter = request.args.get('batter', '')
    bowler = request.args.get('bowler', '')
    
    all_data = read_spark_json('ult_matchups')
    filtered = [row for row in all_data if 
                str(row.get('batter')).lower() == batter.lower() and 
                str(row.get('bowler')).lower() == bowler.lower()]
    return jsonify(filtered)

@app.route('/api/phases', methods=['GET'])
def get_phases():
    batter = request.args.get('batter', '')
    fmt = request.args.get('format', 'All')
    all_data = read_spark_json('ult_phases')
    filtered = [row for row in all_data if str(row.get('batter')).lower() == batter.lower()]
    return jsonify(apply_format_filter(filtered, fmt))

@app.route('/api/venues', methods=['GET'])
def get_venues():
    city = request.args.get('city', '')
    fmt = request.args.get('format', 'All')
    all_data = read_spark_json('ult_venues')
    filtered = [row for row in all_data if str(row.get('city')).lower() == city.lower()]
    filtered = apply_format_filter(filtered, fmt)
    filtered.sort(key=lambda x: x.get('venue_runs', 0), reverse=True)
    return jsonify(filtered[:20])

@app.route('/api/innings', methods=['GET'])
def get_innings():
    batter = request.args.get('batter', '')
    fmt = request.args.get('format', 'All')
    all_data = read_spark_json('ult_innings')
    filtered = [row for row in all_data if str(row.get('batter')).lower() == batter.lower()]
    return jsonify(apply_format_filter(filtered, fmt))

@app.route('/api/extras', methods=['GET'])
def get_extras():
    fmt = request.args.get('format', 'All')
    all_data = read_spark_json('ult_extras')
    filtered = apply_format_filter(all_data, fmt)
    filtered.sort(key=lambda x: x.get('total_extras_conceded', 0), reverse=True)
    return jsonify(filtered[:20])

@app.route('/api/all-cities', methods=['GET'])
def get_all_cities():
    all_data = read_spark_json('ult_venues')
    unique_cities = {row.get('city') for row in all_data if row.get('city')}
    return jsonify(sorted(list(unique_cities)))


@app.route('/api/profile-kpi', methods=['GET'])
def get_profile_kpi():
    player = request.args.get('player', '')
    fmt = request.args.get('format', 'Test')
    all_data = read_spark_json('prof_kpi')
    filtered = [row for row in all_data if str(row.get('batter')).lower() == player.lower() and row.get('match_format') == fmt]
    return jsonify(filtered)

@app.route('/api/profile-bowl', methods=['GET'])
def get_profile_bowl():
    player = request.args.get('player', '')
    fmt = request.args.get('format', 'Test')
    all_data = read_spark_json('prof_bowl')
    filtered = [row for row in all_data if str(row.get('bowler')).lower() == player.lower() and row.get('match_format') == fmt]
    return jsonify(filtered)

@app.route('/api/profile-opp', methods=['GET'])
def get_profile_opp():
    player = request.args.get('player', '')
    fmt = request.args.get('format', 'Test')
    all_data = read_spark_json('prof_opp')
    filtered = [row for row in all_data if str(row.get('batter')).lower() == player.lower() and row.get('match_format') == fmt]
    filtered.sort(key=lambda x: x.get('runs_scored', 0), reverse=True)
    return jsonify(filtered)

@app.route('/', methods=['GET'])
def home():
    return jsonify({"message": "Welcome to the CricketInsight Player Engine API!"})

if __name__ == '__main__':
    print("🚀 Starting Player-Centric Flask Server on port 5000...")
    app.run(debug=True, host='127.0.0.1', port=5000)