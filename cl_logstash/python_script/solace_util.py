"""
Contains mechanism to get the encoded user credentials of a plant's solace server from pstore
"""

import pstore
import base64

class SolacePass:

    def __init__(self):
        self.user = base64.b64encode(bytes(pstore.techUser, 'utf-8'))

    def get_pwd(self, plant):
        keyPass = base64.b64encode(bytes(pstore.pwd[plant], 'utf-8'))
        return keyPass