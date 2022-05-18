""" Contains plant specific configuration
"""


class PlantConfig:
    """ Common class for plant configuration parameters.
    Plant specific parameters are passed during initialization.
    Default parameters are already set.
    """

    def __init__(self, solace_host: list):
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

    solace_port = "1082"
    vpn = "default"


PLANT_CONFIGURATION_COLLECTION = {
    "si": PlantConfig(["si0vm02909.de.bosch.com", "si0vm03481.de.bosch.com"]),
    "an": PlantConfig(["an0vm00030.de.bosch.com", "an0vm00031.de.bosch.com"]),
    "an_old": PlantConfig(["an0vm020.de.bosch.com"]),
    "nh": PlantConfig(["nh0vm00086.apac.bosch.com", "nh0vm00087.apac.bosch.com"]),
    "nh_old": PlantConfig(["nh3vm109.apac.bosch.com"]),
    "clj": PlantConfig(["cljvm00356.emea.bosch.com", "cljvm00357.emea.bosch.com"]),
    "md": PlantConfig(["md0vm00158.emea.bosch.com", "md0vm00159.emea.bosch.com"]),
    "md_old": PlantConfig(["md0vm126.emea.bosch.com"]),
    "htv": PlantConfig(["htvvm00724.emea.bosch.com", "htvvm00725.emea.bosch.com"]),
    "htv_old": PlantConfig(["htvvm612.emea.bosch.com"]),
    "ju": PlantConfig(["ju2vm00257.us.bosch.com","ju2vm00258.us.bosch.com"]),
    "ju_old": PlantConfig(["ju-038l.us.bosch.com"]),
    "rt": PlantConfig(["rt0vm00352.de.bosch.com", "rt0vm00353.de.bosch.com"]),
    "rt_old": PlantConfig(["rt0vm1099.de.bosch.com"]),
    "sz": PlantConfig(["sz0vm00334.de.bosch.com", "sz0vm00335.de.bosch.com"]),
    "sz_old": PlantConfig(["sz0vm292.de.bosch.com"]),
    "szh": PlantConfig(["szhvm00387.apac.bosch.com", "szhvm00388.apac.bosch.com"]),
    "szh_old": PlantConfig(["szhvm224.apac.bosch.com"]),
    "pg": PlantConfig(["pg0vm00018.apac.bosch.com", "pg0vm00063.apac.bosch.com"]),
    "brg": PlantConfig(["brgvm00127.emea.bosch.com", "brgvm00163.emea.bosch.com"]),
    "mop": PlantConfig(["mo0vm00026.emea.bosch.com", "mo0vm00027.emea.bosch.com"]),
    "mop_old": PlantConfig(["mo0vm010.emea.bosch.com"]),
    "wuj": PlantConfig(["wujvm00065.apac.bosch.com", "wujvm00066.apac.bosch.com"]),
    "dummy": PlantConfig(["dummyhost.bosch.com"])
}