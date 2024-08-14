import requests

# from ..config.plant_config import *
# from ..utils.utils import get_technical_cred
from config.plant_config import *
from utils.utils import get_technical_cred


class ClouderaAPISession:
    def __init__(self, host):
        self.base_url = "https://" + host + ":" + str(port) + basic_url
        self.session = requests.Session()
        self.session.auth = get_technical_cred()
        self.session.verify = False
        self.session.allow_redirects = True
        self.session.header = {"Content-Type": "application/json", "Accept": "application/json"}

    def get(self, path='', **kwargs):
        response = None
        try:
            response = self.session.get(self.base_url + path, **kwargs)
            response.raise_for_status()
        except requests.exceptions.HTTPError as err:
            raise SystemExit(err)
        except requests.exceptions.RequestException as err2:
            raise SystemExit(err2)
        return response

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.session.close()
