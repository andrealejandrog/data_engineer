from airflow.hooks.base import BaseHook
import requests


# hook to interact with the Rick and Morty API
class RickAndMortyHook(BaseHook):
    def __init__(self, conn_id: str, **kwargs):
        super().__init__(**kwargs)
        self.conn_id = conn_id
        self.conn = self.get_connection(self.conn_id)


    # returns the host URL from the connection
    def get_conn(self):
        return self.conn.host
    
    #gets the list of all characters from the API

    def get_all_characters(self):
        base_url = self.get_conn()
        endpoint = f"{base_url}/api/character"
        characters = []
        page = 1
        
        while True:
            self.log.info(f"getting page {page} from character...")
            response = requests.get(endpoint, params={'page': page})
            response.raise_for_status()
            data = response.json()
            characters.extend(data['results'])
            
            if data['info']['next']:
                page += 1
            else:
                break
        
        self.log.info(f"we foun around {len(characters)} characters.")
        return characters