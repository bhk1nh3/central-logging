"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import base64

import pstore


class SolacePass:

    def __init__(self):
        self.user = base64.b64encode(bytes(pstore.techUser, 'utf-8'))

    def get_pwd(self, plant):
        keyPass = base64.b64encode(bytes(pstore.pwd[plant], 'utf-8'))
        return keyPass
