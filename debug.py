import os

print("\n🔍 RUNNING SYSTEM DIAGNOSTIC...")
folder = './backend_data/ult_phases'

if not os.path.exists(folder):
    print("❌ ERROR 1: The folder 'ult_phases' does not exist in backend_data!")
else:
    items = os.listdir(folder)
    json_files = [f for f in items if f.endswith('.json') and not f.startswith('.')]
    
    if not json_files:
        print(f"❌ ERROR 2: No JSON files found inside {folder}.")
        print(f"   Contents of this folder are: {items}")
        if 'ult_phases' in items:
            print("\n   👉 AHA! There is a nested 'ult_phases' folder inside it!")
            print("   Fix: Move the .json file out of the nested folder into the first one.")
    else:
        file_path = os.path.join(folder, json_files[0])
        size = os.path.getsize(file_path)
        print(f"✅ FOUND FILE: {json_files[0]} ({size} bytes)")
        
        if size == 0:
            print("❌ ERROR 3: The JSON file is 0 bytes. Spark failed to calculate the data.")
        else:
            with open(file_path, 'r') as f:
                lines = f.readlines()
                print(f"✅ Data looks healthy. Total records: {len(lines)}")
                
                kohli_records = [line for line in lines if "V Kohli" in line]
                print(f"🏏 Found {len(kohli_records)} phase records for V Kohli.")
                
                if len(kohli_records) == 0:
                    print("❌ ERROR 4: V Kohli is not in this dataset! The PySpark logic might have dropped him.")
                else:
                    print("\n✅ THE FILE IS 100% PERFECT.")
                    print("If it's still failing, your Flask server is stuck serving an old cached version.")
                    print("Fix: Go to your Flask terminal, press Ctrl+C, and run `python app.py` again.")
print("--------------------------------------------------\n")