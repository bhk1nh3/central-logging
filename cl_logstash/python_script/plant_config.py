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
    "an": PlantConfig(["an0vm020.de.bosch.com"]),
    "rt": PlantConfig(["rt0vm1099.de.bosch.com"]),
    "md": PlantConfig(["md0vm126.emea.bosch.com"]),
    "szh": PlantConfig(["szhvm224.apac.bosch.com"]),
    "nh": PlantConfig(["nh3vm109.apac.bosch.com"]),
    "sz": PlantConfig(["sz0vm292.de.bosch.com"]),
    "clj": PlantConfig(["cljvm00356.emea.bosch.com","cljvm00357.emea.bosch.com"]),
    "ju": PlantConfig(["ju2vm00257.us.bosch.com","ju2vm00258.us.bosch.com"]),
    "htv": PlantConfig(["htvvm00724.emea.bosch.com","htvvm00725.emea.bosch.com"]),
    "dummy": PlantConfig(["dummyhost.bosch.com"])
}