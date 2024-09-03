<!---

	Copyright (c) 2009, 2018 Robert Bosch GmbH and its subsidiaries.
	This program and the accompanying materials are made available under
	the terms of the Bosch Internal Open Source License v4
	which accompanies this distribution, and is available at
	http://bios.intranet.bosch.com/bioslv4.txt

-->

# Project Name  <!-- omit in toc -->

[![License: BIOSL v4](http://bios.intranet.bosch.com/bioslv4-badge.svg)](#license)

This repository contains a first version of a logstash instance.
In the current version it consumes data from a sample logfile line by line, refactors every line into their components, 
and sends it to elasticsearch.

## Table of Contents  <!-- omit in toc -->

- [Getting Started](#getting-started)
- [Contribution Guidelines](#contribution-guidelines)
- [Configure Git and correct EOL handling](#configure-Git-and-correct-EOL-handling)
- [Feedback](#feedback)
- [About](#about)
  - [Maintainers](#maintainers)
  - [Contributors](#contributors)
  - [3rd Party Licenses](#3rd-party-licenses)
  - [Used Encryption](#used-encryption)
  - [License](#license)

## Getting Started <a name="getting-started"></a>

Execute ```docker-compose up -d``` in the root of this project.  
You will need to either add an environment file to overwrite placeholders in `docker-compose.yml`, or set them in the `docker-compose.yml` directly.

## Contribution Guidelines <a name="contribution-guidelines"></a>

Use this section to describe or link to documentation which explaining how users can make contributions to the contents of this repository. Consider adopting the [BIOS way of facilitating contributions](http://bos.ch/ygF).

## Configure Git and correct EOL handling <a name="configure-Git-and-correct-EOL-handling"></a>
Here you can find the references for [Dealing with line endings](https://help.github.com/articles/dealing-with-line-endings/ "Wiki page from Social Coding"). 

Every time you press return on your keyboard you're actually inserting an invisible character called a line ending. Historically, different operating systems have handled line endings differently.
When you view changes in a file, Git handles line endings in its own way. Since you're collaborating on projects with Git and GitHub, Git might produce unexpected results if, for example, you're working on a Windows machine, and your collaborator has made a change in OS X.

To avoid problems in your diffs, you can configure Git to properly handle line endings. If you are storing the .gitattributes file directly inside of your repository, than you can asure that all EOL are manged by git correctly as defined.


## Feedback <a name="feedback"></a>

Consider using this section to describe how you would like other developers
to get in contact with you or provide feedback.

## About <a name="about"></a>

### Maintainers <a name="maintainers"></a>

* Florian Jetter (AE/PJ-SW43)
* Kumar Rahul (AE/MSD-DAP-IN)
* Hari Priya S (AE/MSD-DAP-IN) 

### Contributors <a name="contributors"></a>

Consider listing contributors in this section to give explicit credit. You could also ask contributors to add themselves in this file on their own.

### 3rd Party Licenses <a name="3rd-party-licenses"></a>

You must mention all 3rd party licenses (e.g. OSS) licenses used by your
project here. Example:

| Name | License | Type |
|------|---------|------|
| [Apache Felix](http://felix.apache.org/) | [Apache 2.0 License](http://www.apache.org/licenses/LICENSE-2.0.txt) | Dependency

### Used Encryption <a name="used-encryption"></a>

Declaration of the usage of any encryption (see BIOS Repository Policy §4.a).

### License <a name="license"></a>

[![License: BIOSL v4](http://bios.intranet.bosch.com/bioslv4-badge.svg)](#license)

> Copyright (c) 2009, 2018 Robert Bosch GmbH and its subsidiaries.
> This program and the accompanying materials are made available under
> the terms of the Bosch Internal Open Source License v4
> which accompanies this distribution, and is available at
> http://bios.intranet.bosch.com/bioslv4.txt

<!---
    Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
    This program and the accompanying materials are made available under
    the terms of the Bosch Internal Open Source License v4
    which accompanies this distribution, and is available at
    http://bios.intranet.bosch.com/bioslv4.txt
-->
