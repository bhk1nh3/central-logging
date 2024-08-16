"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""


class PlantConfig:
    """ Common class for plant configuration parameters.
    Plant specific parameters are passed during initialization.
    Default parameters are already set.
    """

    def __init__(self, solace_host: list, cluster: str):
        """ Initialize PlantConfig instance

        Params:
        -------
        solace_host
            solace server name, e.g. ["an0vm020.de.bosch.com"] or ["cljvm00356.emea.bosch.com","cljvm00357.emea.bosch.com"]

        Returns
        -------
            instance of PlantConfig
        """
        self.solace_host = solace_host
        self.cluster = cluster

    solace_port = "1082"


PLANT_CONFIGURATION_COLLECTION = {
    "si": PlantConfig(["si0vm02909.de.bosch.com", "si0vm03481.de.bosch.com"], "Sio1"),
    "an": PlantConfig(["an0vm00030.de.bosch.com", "an0vm00031.de.bosch.com"], "AnP"),
    "an_old": PlantConfig(["an0vm020.de.bosch.com"], "AnP"),
    "nh": PlantConfig(["nh0vm00086.apac.bosch.com", "nh0vm00087.apac.bosch.com"], "NhP1"),
    "nh_old": PlantConfig(["nh3vm109.apac.bosch.com"], "NhP1"),
    "clj": PlantConfig(["cljvm00356.emea.bosch.com", "cljvm00357.emea.bosch.com"], "CljP"),
    "md": PlantConfig(["md0vm00158.emea.bosch.com", "md0vm00159.emea.bosch.com"], "MdP"),
    "md_old": PlantConfig(["md0vm126.emea.bosch.com"], "MdP"),
    "htv": PlantConfig(["htvvm00724.emea.bosch.com", "htvvm00725.emea.bosch.com"], "HtvP"),
    "htv_old": PlantConfig(["htvvm612.emea.bosch.com"], "HtvP"),
    "ju": PlantConfig(["ju2vm00257.us.bosch.com", "ju2vm00258.us.bosch.com"], "Jup1"),
    "rt": PlantConfig(["rt0vm00352.de.bosch.com", "rt0vm00353.de.bosch.com"], "RtP2"),
    "rt_old": PlantConfig(["rt0vm1099.de.bosch.com"], "RtP2"),
    "sz": PlantConfig(["sz0vm00334.de.bosch.com", "sz0vm00335.de.bosch.com"], "SzP"),
    "sz_old": PlantConfig(["sz0vm292.de.bosch.com"], "SzP"),
    "szh": PlantConfig(["szhvm00387.apac.bosch.com", "szhvm00388.apac.bosch.com"], "SzhP1"),
    "szh_old": PlantConfig(["szhvm224.apac.bosch.com"], "SzhP1"),
    "pg": PlantConfig(["pg0vm00018.apac.bosch.com", "pg0vm00063.apac.bosch.com"], "PgP1"),
    "brg": PlantConfig(["brgvm00127.emea.bosch.com", "brgvm00163.emea.bosch.com"], "BrgP"),
    "mop": PlantConfig(["mo0vm00026.emea.bosch.com", "mo0vm00027.emea.bosch.com"], "MoP"),
    "mop_old": PlantConfig(["mo0vm010.emea.bosch.com"], "MoP"),
    "wuj": PlantConfig(["wujvm00065.apac.bosch.com", "wujvm00066.apac.bosch.com"], "WujP"),
    "dummy": PlantConfig(["dummyhost.bosch.com"], "dummy")
}
