<!---

	Copyright (c) 2018 Robert Bosch GmbH and its subsidiaries.
	This program and the accompanying materials are made available under
	the terms of the Bosch Internal Open Source License v4
	which accompanies this distribution, and is available at
	http://bios.intranet.bosch.com/bioslv4.txt

-->

#  Central Logging

![BIOSL v4](./docs/source/images/License-BIOSL_v4-blue.svg)

## Table of Contents

- [About](#about)
- [Maintainers](#maintainers)
- [License](#license)
- [How to use](#getting-started)
- [Contributors](#contributors)
- [Contribution Guidelines](#contribution-guidelines)
- [3rd Party Licenses](#3rd-party-licenses)
- [Used Encryption](#used-encryption)
- [Feedback](#feedback)

## Getting Started <a name="getting-started"></a>

Execute ```docker-compose up -d``` in the root of this project.  
You will need to either add an environment file to overwrite placeholders in `docker-compose.yml`, or set them in the `docker-compose.yml` directly.

## Contribution Guidelines <a name="contribution-guidelines"></a>

Use this section to describe or link to documentation which explaining how users can make contributions to the contents of this repository. Consider adopting the [BIOS way of facilitating contributions](http://bos.ch/ygF).

## Feedback <a name="feedback"></a>

Consider using this section to describe how you would like other developers
to get in contact with you or provide feedback.

## About <a name="about"></a>

This repository contains all the code related to monitoring data pipelines.
In the current version it consumes data from a sample logfile line by line, refactors every line into their components, 
and sends it to elasticsearch. Its use is restricted to internal purposes within the Robert Bosch group.

## Code Coverage Report

- Summary: https://pages.github.boschdevcloud.com/bios-asc/central-logging/code-coverage-results.html
- Detailed: https://pages.github.boschdevcloud.com/bios-asc/central-logging/coverage/index.html  


### Maintainers <a name="maintainers"></a>

* Florian Jetter (ME/PJ-SW43)
* Kumar Rahul (ME/MSD-DAP-IN)
* Hari Priya S (ME/MSD-DAP-IN) 
* Gowtham R (ME/MSD-DAP-IN)

### Contributors <a name="contributors"></a>

- [Jens Schreiter](mailto:Jens.Schreiter@de.bosch.com)

### 3rd Party Licenses <a name="3rd-party-licenses"></a>

You must mention all 3rd party licenses (e.g. OSS) licenses used by your
project here. Example:

| Name | License | Type |
|------|---------|------|
| [Apache Felix](http://felix.apache.org/) | [Apache 2.0 License](http://www.apache.org/licenses/LICENSE-2.0.txt) | Dependency

### Used Encryption <a name="used-encryption"></a>

Declaration of the usage of any encryption (see BIOS Repository Policy §4.a).

### License <a name="license"></a>

The code in this repository is licensed under the [Bosch Internal Open Source License Version 4](./LICENSE.md).
