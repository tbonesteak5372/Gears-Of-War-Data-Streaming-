import random
from datetime import datetime, timezone
import json 
import time 
import json 

def match_stats():
    """Emulator to create match stats"""
    # To make ID unique 
    id_generator = random.randint(1, 100000)
    # generate score
    score = random.randint(0,15000)
    # determine if the player quit
    quit = "Yes" if score == 0 else "No"
    # generate win or loss
    win_or_lose = ['Win', 'Loss']
    # determine region
    region = 'North America' if id_generator % 2 == 0 else 'South America'
    # Data that will be converted to json
    data = {
        "player_id": f"player_{id_generator}",
        "eliminations": random.randint(0,141),
        "deaths": random.randint(0, 25),
        "score": score,
        "quit": quit,
        "win_or_loss": random.choice(win_or_lose) if quit == 'No' else "Yes",
        "region": region,
        "event_time": datetime.now(timezone.utc).isoformat()
    }
    print("Data sucessfully created")

    return data 

def create_json(data):
    """Function that converts python dict to JSON"""
    json_data = json.dumps(data)
    return json_data

def main():
    data = match_stats()
    create_json(data=data)


if __name__ == "__main__":
    main()




    



