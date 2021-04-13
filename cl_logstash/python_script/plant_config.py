""" Contains plant specific configuration
"""


class PlantConfig:
    """ Common class for plant configuration parameters.
    Plant specific parameters are passed during initialization.
    Default parameters are already set.
    """

    def __init__(self, solace_host: str):
        """ Initialize PlantConfig instance

        Params:
        -------
        solace_host
            solace server name, e.g. an0vm020.de.bosch.com

        Returns
        -------
            instance of PlantConfig
        """
        self.solace_host = solace_host

    solace_port = "1082"
    vpn = "default"


PLANT_CONFIGURATION_COLLECTION = {
    "an": PlantConfig("an0vm020.de.bosch.com"),
    "brg": PlantConfig("brgvm00127.emea.bosch.com"),
    "clj": PlantConfig("cljvm292.emea.bosch.com"),
    "htv": PlantConfig("htvvm612.emea.bosch.com"),
    "ju": PlantConfig("ju-038l.us.bosch.com"),
    "md": PlantConfig("md0vm126.emea.bosch.com"),
    "mo": PlantConfig("mo0vm010.emea.bosch.com"),
    "nh": PlantConfig("nh3vm109.apac.bosch.com"),
    "rt": PlantConfig("rt0vm1099.de.bosch.com"),
    "si": PlantConfig("si0vm02909.de.bosch.com"),
    "sz": PlantConfig("sz0vm292.de.bosch.com"),
    "szh": PlantConfig("szhvm224.apac.bosch.com"),
    "dummy": PlantConfig("dummyhost.bosch.com"),
}
