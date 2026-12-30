# Academic Data Analytics Platform

![Python](https://img.shields.io/badge/Python-3.11-blue?logo=python&logoColor=white)
![Dash](https://img.shields.io/badge/Dash-3.0.4-119DFF?logo=plotly&logoColor=white)
![Plotly](https://img.shields.io/badge/Plotly-6.0.1-3F4F75?logo=plotly&logoColor=white)
![Flask](https://img.shields.io/badge/Flask-3.0.3-000000?logo=flask&logoColor=white)
![MySQL](https://img.shields.io/badge/MySQL-8.4-4479A1?logo=mysql&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB-4.10.1-47A248?logo=mongodb&logoColor=white)
![Neo4j](https://img.shields.io/badge/Neo4j-5.28.1-008CC1?logo=neo4j&logoColor=white)
![Pandas](https://img.shields.io/badge/Pandas-2.2.3-150458?logo=pandas&logoColor=white)

**CS411 Database Systems - Final Project**  
**Author:** Ningyuan Xie  
**Instructor:** Prof. Kevin Chen-Chuan Chang  
**Institution:** University of Illinois Urbana-Champaign

---

## Table of Contents
- [1. Title: GradXplorer](#1-title-gradxplorer)
- [2. Purpose](#2-purpose)
  - [2.1 Application Scenario](#21-application-scenario)
  - [2.2 Target Users](#22-target-users)
  - [2.3 Objectives](#23-objectives)
- [3. Demo](#3-demo)
- [4. Installation](#4-installation)
  - [4.1 Option 1: Install Packages from requirements.txt](#41-option-1-install-packages-from-requirementstxt)
  - [4.2 Option 2: Use Conda](#42-option-2-use-conda)
  - [4.3 Configure databases](#43-configure-databases)
  - [4.4 Run locally](#44-run-locally)
    - [Set up SSH keys on macOS](#set-up-ssh-keys-on-macos)
    - [Start and stop GradXplorer](#start-and-stop-gradxplorer)
  - [4.5 PythonAnywhere deployment](#45-pythonanywhere-deployment)
  - [4.6 Neo4j TLS and scheduled jobs](#46-neo4j-tls-and-scheduled-jobs)
- [5. Usage](#5-usage)
  - [5.1 Top 10 Trending Keywords in Publications](#51-widget-1-top-10-trending-keywords-in-publications)
  - [5.2 User-selected Favorite Keywords](#52-widget-2-user-selected-favorite-keywords)
  - [5.3 Faculty Members Relevant to Selected Keywords](#53-widget-3-faculty-members-relevant-to-selected-keywords)
  - [5.4 Faculty Members with the Highest KRC for Selected Keywords](#54-widget-4-faculty-members-with-the-highest-krc-for-selected-keywords)
  - [5.5 Top Keywords in Faculty Interests from Selected Universities](#55-widget-5-top-10-keywords-in-faculty-interests-from-selected-universities)
  - [5.6 Top Universities Collaborated with Selected Universities](#56-widget-6-top-10-universities-collaborated-with-selected-universities)
- [6. Design](#6-design)
  - [6.1 Frontend](#61-frontend-dash-plotly)
  - [6.2 Backend](#62-backend-flask--python)
  - [6.3 Database Layer](#63-database-layer-mysql-mongodb-neo4j)
- [7. Implementation](#7-implementation)
  - [7.1 Detailed Implementation](#71-detailed-implementation)
  - [7.2 Frameworks & Libraries](#72-frameworks--libraries)
- [8. Database Techniques](#8-database-techniques)
  - [8.1 Indexing](#81-indexing)
  - [8.2 Prepared Statements](#82-prepared-statements)
  - [8.3 Transactions](#83-transactions)
- [9. Contributions](#9-contributions)

---

## 1. Title: GradXplorer
**Navigate academia, discover top schools, and find leading researchers with ease!**

All the code used is available in this repository.

This Dash app is now deployed on PythonAnywhere: [GradXplorer](https://cs411-ningyuanxie.pythonanywhere.com/)

---

## 2. Purpose

### 2.1 Application Scenario
Students preparing for graduate school applications often struggle to find reliable information on:  
- **Top universities** in their fields of interest
- **Leading researchers** and their affiliated institutions
- **Trending academic topics** shaping research today

**GradXplorer** centralizes this information, making it accessible and easy to explore.

### 2.2 Target Users
- **Undergraduate students** considering graduate school
- **Researchers** seeking collaboration opportunities
- **Professionals** exploring further education in academia

### 2.3 Objectives
- **Guide** users in identifying the best academic programs for their field.
- **Highlight** influential researchers and their contributions.
- **Assist** potential scholars in understanding the current trending topics.

Stay ahead in the academic world with **GradXplorer**!


---

## 3. Demo
**Link to video demo:** [Demo Video](https://mediaspace.illinois.edu/media/t/1_gezkl50u)


---

## 4. Installation
GradXplorer uses the Academic World datasets from CS411 MP4 (MySQL) and MP3 (MongoDB and Neo4j). The repository does not include production data or credentials. Choose one environment setup below.

### 4.1 Option 1: Install Packages from requirements.txt
```bash
python3.11 -m venv venv
source venv/bin/activate
python -m pip install -r requirements.txt
```

### 4.2 Option 2: Use Conda
```bash
conda create -n cs411 python=3.11 pip
conda activate cs411
python -m pip install -r requirements.txt
```

### 4.3 Configure databases

Copy [`.env.example`](.env.example) to `.env` in the project root if you do not already have one. Keep it private (`chmod 600 .env`). Environment variables take precedence over file values.

| Service | Settings | Used by |
|---|---|---|
| PythonAnywhere MySQL 8.4 | `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME` | Trends, keyword options, faculty search, rankings and university details |
| MongoDB Atlas | `MONGODB_URI` with access to `academicworld` | Trends and rankings |
| Neo4j Aura | `NEO4J_URI` (`neo4j+s://…`), `NEO4J_USERNAME`, `NEO4J_PASSWORD`, `NEO4J_DATABASE` (default `neo4j`) | University interests and collaborations |

The initial layout does not query databases. Widgets 5 and 6 share a single Neo4j university lookup after the page loads. Keyword and university lists are cached for five minutes per worker. Counts and selected results are queried on demand. Use a development copy for delete and restore tests. These controls change shared data, and restore affects all soft-deleted records of that type.

### 4.4 Run locally

Already configured this Mac? Skip to [Start and stop GradXplorer](#start-and-stop-gradxplorer).

The [launcher](scripts/run_pythonanywhere.sh) uses a paid US PythonAnywhere account with [SSH forwarding](https://help.pythonanywhere.com/pages/AccessingMySQLFromOutsidePythonAnywhere/). Set `DB_USER` in the local `.env` to your PythonAnywhere username and leave `DB_PASSWORD` empty. The launcher reads the MySQL password from the remote `~/.my.cnf` over SSH and passes it to Dash in memory. The remote database must be named `USERNAME$academicworldmini`.

#### Set up SSH keys on macOS

Run these steps once per Mac. Replace `USERNAME` with the same case-sensitive username as `DB_USER`.

**1. Create a dedicated key.** Choose a passphrase when prompted. If the key already exists, reuse it and skip key generation. Never overwrite an existing key.

```bash
mkdir -p ~/.ssh
chmod 700 ~/.ssh
ssh-keygen -t ed25519 -a 64 -f ~/.ssh/gradxplorer_pythonanywhere -C "GradXplorer on macOS"
```

**2. Save the key passphrase in macOS Keychain and register the public key.** On first connection, compare the displayed host fingerprint with [PythonAnywhere’s published fingerprint](https://help.pythonanywhere.com/pages/SSHAccess/) before accepting. Enter your PythonAnywhere website password if prompted by `ssh-copy-id`.

```bash
/usr/bin/ssh-add --apple-use-keychain ~/.ssh/gradxplorer_pythonanywhere
ssh-copy-id -i ~/.ssh/gradxplorer_pythonanywhere.pub USERNAME@ssh.pythonanywhere.com
```

Only the `.pub` file belongs on the server. Keep the private key in `~/.ssh` on your Mac.

**3. Configure SSH.** Add this block to `~/.ssh/config`, or update the existing entry for this host. Place it before any general `Host *` settings.

```sshconfig
Host ssh.pythonanywhere.com
    User USERNAME
    IdentityFile ~/.ssh/gradxplorer_pythonanywhere
    IdentitiesOnly yes
    UseKeychain yes
```

**4. Verify password-free access.** The command should print your PythonAnywhere username without prompting for a password. If it fails, check the username, key path and public key registration.

```bash
chmod 600 ~/.ssh/config
ssh -o BatchMode=yes -o ControlPath=none -T ssh.pythonanywhere.com whoami
```

#### Start and stop GradXplorer

**Start with Conda** from any Terminal window. These commands assume the repository is in `~/git/academic-dash-app`. Adjust the path if you cloned it elsewhere. If you use the virtual environment from section 4.1, replace `conda activate cs411` with `source venv/bin/activate`.

```bash
cd ~/git/academic-dash-app
conda activate cs411
bash scripts/run_pythonanywhere.sh
```

Open [GradXplorer on localhost](http://127.0.0.1:8050/) and leave the launch window open.

**Stop from the launch window** by pressing **Ctrl+C**. Alternatively, **stop from any other Terminal window** with this command, even if Conda is inactive:

```bash
bash ~/git/academic-dash-app/scripts/stop_pythonanywhere.sh
```

Both methods stop the local dashboard and close its SSH tunnel. The stop script checks the session recorded by this checkout’s launcher. It leaves unrelated processes and the deployed website running. If you see `Address already in use`, run the stop command before restarting. For a session started before this script was added, use Ctrl+C in its original window.

After shutdown, you can leave the Conda environment in the original window:

```bash
conda deactivate
```

SSH forwards `127.0.0.1:3307` on your Mac to MySQL port `3306` at PythonAnywhere. Dash listens on `127.0.0.1:8050`. Both local ports must be free before launch. MongoDB and Neo4j connect directly using the settings in section 4.3.

**The local app uses live data.** Deleting or restoring records affects the deployed dashboard too.

For an independent MySQL instance, configure its five `DB_*` settings in `.env` and run `python app/app.py` on a trusted development network. This entry point enables debug mode on all interfaces.

### 4.5 PythonAnywhere deployment

The [live dashboard](https://cs411-ningyuanxie.pythonanywhere.com/) runs under WSGI with Python 3.10. In the server-side `.env`, use the database host listed on the Databases tab, port 3306, the account username and the separate MySQL password. The US host format is `USERNAME.mysql.pythonanywhere-services.com`. Use the full database name, including the literal dollar sign, for example `DB_NAME='USERNAME$academicworldmini'`. No SSH tunnel is needed on the server.

#### Automatic deployment

[GitHub Actions](https://github.com/ningyuan-xie/academic-dash-app/actions/workflows/deploy.yml) runs the Python 3.10 tests on pushes to `main`. To retry the latest commit, select **Run workflow** on `main`. The repository's weekly activity commit uses GitHub's own token and does not trigger another workflow.

1. The test job installs `requirements.txt`, checks dependencies and runs `python -m unittest discover -s tests -v` without production secrets.
2. The deployment job uses the `pythonanywhere` environment, restricted to `main`. A dedicated SSH key can only invoke the server's deployment command. The server fetches public `main`, rejects a mismatched commit and installs `requirements.txt` in the candidate release and checks the Dash layout before switching releases.
3. PythonAnywhere resolves `~/.gx-deploy/current` to one release per worker. Switching that link and touching the WSGI file triggers a [reload](https://help.pythonanywhere.com/pages/ReloadWebApp). Requests may be delayed during the restart.
4. The runner checks the public revision header, layout and six widgets, including both chart backends and the collaboration detail lookup. Failed checks or missing confirmation within six minutes restore the previous release and reload it. These checks leave shared faculty and keyword records intact.

**Maintenance.** Keep the production `.env` in `~/mysite/academic-dash-app` on PythonAnywhere. Each release links to it. To add or upgrade a package, edit `requirements.txt` and push to `main`. Each release builds a fresh Python 3.10 virtual environment with access to the server’s existing packages to conserve disk space. Pip installs missing or changed versions into that release only. WSGI prioritizes those packages. The previous release keeps its own environment for rollback. An installation or startup failure stops deployment before the switch. Removing a requirement stops explicitly installing it, though shared or transitive packages may still be available. Packages requiring unsupported native libraries or more storage than the account allows may require server changes. No scheduled ping is needed for the paid web app or MySQL.

The server copies of [server.py](deploy/server.py) and [wsgi.py](deploy/wsgi.py) are separately installed under `~/.gx-deploy/deploy/` and the site's WSGI path respectively. Changes to these two bootstrap files require manual review and installation. The environment secret `PYTHONANYWHERE_DEPLOY_KEY` pairs with the restricted public key in `~/.ssh/authorized_keys`. The server host key is pinned in `deploy/known_hosts`. Keep private keys out of Git.

Run `python deploy/verify.py` to check the live dashboard independently. To roll back a confirmed release, revert the offending commit on `main` and push the revert.

### 4.6 Neo4j TLS and scheduled jobs

An outdated system CA store can cause Aura to report `Unable to retrieve routing information` during the TLS handshake. The app and heartbeat use `certifi.where()` as the default `SSL_CERT_FILE` and respect an explicit override. Keep certificate and hostname verification enabled. To check an override, run `python -m certifi` in the same environment as the app. Avoid copying a machine-specific CA path between hosts.

GitHub Actions runs the Aura heartbeat every six hours using only `NEO4J_URI`, `NEO4J_USERNAME` and `NEO4J_PASSWORD` as repository secrets. The weekly repository activity workflow updates `.keepalive`. Neither job needs MySQL credentials.

---

## 5. Usage
**GradXplorer** provides an intuitive web-based interface for exploring academic data. After running the main entry file `app.py`, the application will launch at [http://127.0.0.1:8050/](http://127.0.0.1:8050/).

### 5.1 Widget 1: Top 10 Trending Keywords in Publications
This widget provides a high-level view of research trends by displaying the top 10 trending keywords for a selected year. 

Users can select a database source and adjust the slider to specify a year; the widget will update dynamically.

Database **MongoDB** and **MySQL** are used to store and retrieve this data.

### 5.2 Widget 2: User-selected Favorite Keywords
Type part of a keyword to see up to 30 options, with prefix matches first. Select a keyword and click **ADD**. The full list stays on the server.

By default, the selection includes five pre-selected AI-related themes, and users can add or remove favorite keywords as needed. In addition, a pie chart will reflect the current selection in real-time.

This control widget will also change the input keywords selection for **Widget 3** and **Widget 4** below.

MySQL supplies the available keywords. Favorites live in browser memory and reset on refresh.

### 5.3 Widget 3: Faculty Members Relevant to Selected Keywords
Using the configured keyword selection dynamically generated by **Widget 2**, this widget lists all relevant faculty members and their affiliated universities.

Users can also **delete or restore faculty records** in the backend database during research and selection. A separate viewer provides a real-time count of faculty members currently in the database, reflecting these changes dynamically. These updates will impact the backend database **MySQL**.

Database **MySQL** is used to store and retrieve this data.

### 5.4 Widget 4: Faculty Members with the Highest KRC for Selected Keywords
This widget helps identify top faculty members based on their **Keyword-Relevant Citation (KRC) score**. 

Users can choose from one of the two database sources, select a pre-selected keyword dynamically generated by **Widget 2**, and pick a university to view faculty with the highest KRC scores in the selected field.

Database **MongoDB** and **MySQL** are used to store and retrieve this data.

### 5.5 Widget 5: Top 10 Keywords in Faculty Interests from Selected Universities
This widget identifies the most common research keywords among faculty at a specific university, complementing the insights from **Widget 1**.

Users can also **delete or restore keywords** in the backend database, with real-time updates displayed in a separate viewer that tracks the number of keywords currently stored in the database. These updates will impact the backend database **Neo4j**.

Database **Neo4j** is used to store and retrieve this data.

### 5.6 Widget 6: Top 10 Universities Collaborated with Selected Universities
This widget visualizes institutional research collaborations. Specifically, users can select a university to view its **top 10 collaborating institutions** including the number of coauthors, helping users understand academic partnerships and research networks.

Users can also click on the generated sunburst chart to view basic information about the selected university, including its name, total faculty count, and logo if available. For universities with strong CS programs, the coauthor ratio (number of coauthors / total faculty count) among their collaborating institutions is usually higher.

Database **Neo4j** and **MySQL** are used to store and retrieve this data.

---

## 6. Design

**GradXplorer** follows a **dashboard-driven** approach using Dash Plotly to present interactive data visualizations. Overall, the application is structured using a **three-tier architecture**:

### 6.1 Frontend (Dash Plotly)
Provides an interactive user interface with data filtering and visualization features. This is achieved through a combination of **six** Dash widgets, including bar charts, pie charts, data tables, and sunburst charts. They are arranged in a rectangular layout that is aesthetically pleasing and easy to navigate.

### 6.2 Backend (Flask & Python)
Handles business logic, processes user requests, and acts as an intermediary between the frontend and the database. This includes database connection management, query execution, data transformation, and callback functions that respond to user interactions.

### 6.3 Database Layer (MySQL, MongoDB, Neo4j)
Stores relational, document, and graph Academic World data for efficient retrieval. Specifically: widget 1 and 4 use **MongoDB**; widget 1, 2, 3, 4, and 6 use **MySQL**; widget 5 and 6 use **Neo4j**.


---

## 7. Implementation

### 7.1 Detailed Implementation

- `app.py` – Main entry point for the application, structured using standard Dash app logic: app initialization, database initialization, layout setting, callback functions, and application execution. Most functions are defined in separate files to follow good software engineering practices and modularization.
- `mysql_utils.py` – Defines functions to connect and disconnect from MySQL, as well as functions for querying, deleting, and restoring backend data.
- `mongodb_utils.py` – Defines functions to connect and disconnect from MongoDB, along with functions for querying backend data.
- `neo4j_utils.py` – Defines functions to connect and disconnect from Neo4j, as well as functions for querying, deleting, and restoring backend data.
- `layout_utils.py` – Defines various Python classes to construct configurable widgets for reusability, including `GraphWidget`, `ControlWidget`, `TableWidget`, `CountDisplayWidget`, `DeleteWidget`, `RestoreWidget`, and `RefreshWidget`.
- `layout.py` – Uses self-defined widget classes to structure the actual application layout; also provides various IDs for each widget.
- `callbacks-utils.py` – Contains helper functions for various graphing functions used in `callbacks.py`, including `create_bar_chart`, `create_pie_chart`, `create_data_table`, `create_sunburst_chart`, `create_section_header`, and `create_info_table`.
- `callbacks.py` – Applies the callback decorator to the functions from the aforementioned `*_utils.py` files, linking them to the corresponding widgets through widget IDs from `layout.py`. This file contains all the callback functions that handle user interactions and update the dashboard accordingly.


### 7.2 Frameworks & Libraries
- **Pandas** – Used for DataFrame operations necessary to plot certain graphs.
- **Dash Plotly** – Used for building interactive dashboards.
- **Flask** – Handles backend logic and API requests.  
- **Database-related Frameworks** – Libraries used to interact with backend databases: `mysql.connector`, `pymongo`, and `neo4j`.


---

## 8. Database Techniques

### 8.1 Indexing
- `mongodb_utils.py` constructs indexes to optimize query performance for the following two functions:
  - `find_most_popular_keywords_mongo(year)`
  - `find_top_faculties_with_highest_KRC_keyword(keyword, affiliation)`
- `mysql_utils.py` also constructs indexes to optimize query performance for the following function:
  - `find_most_popular_keywords_sql(year)`

### 8.2 Prepared Statements
- `mysql_utils.py` applies prepared statements to prevent **SQL injection attacks** by separating query logic from input parameters:
  - `find_faculty_relevant_to_keyword(keyword: str)`

### 8.3 Transactions
- `mysql_utils.py` uses transactions during deletion and restoration to ensure **atomicity**, maintain **data consistency**, and provide **isolation**:
  - `delete_faculty(faculty_id)`
  - `restore_faculty()`
- `neo4j_utils.py` also uses transactions during deletion and restoration for the following functions:
  - `delete_keyword(keyword_id)`
  - `restore_keyword()`


---

## 9. Contributions
**This app was solely developed by Ningyuan Xie.**
