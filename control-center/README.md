# AirPC Control Center

The hosted, multi-customer web portal at **https://airpc.my**: a static site on Netlify, a .NET 10 API on an Azure Web App and an Azure SQL database. Operators manage customers, staff logins, API connections and ERP pipeline settings. **Run and Stop do nothing yet:** no worker connects this portal to the sync engine in `engine/`.

| Folder or file | What is in it |
|---|---|
| `site/` | The web page source (HTML, CSS, JavaScript, Netlify rules). Edit here |
| `backend/` | The API. `wwwroot/index.html` is **generated** from `site/` by `build.py`; do not edit it |
| `sql/` | Database migrations `01` to `05`, run in order, and one repair script |
| `tests/` | JavaScript tests (offline), a database test and a live HTTP check |
| `build.py` | Builds `dist/`: the deployment zips and the combined SQL script for 03 to 05 |
| `deploy.sh` | Deploys the backend from Azure Cloud Shell |

Run these from this folder:

```bash
python3 build.py                                            # after any change in site/, before deploying
npm install --prefix ~/.airpc-test jsdom                    # once; keeps node_modules out of the repository
JSDOM_PATH=~/.airpc-test/node_modules/jsdom node --test tests/workspace.test.cjs tests/verify-dom.cjs   # Node 20+
```

The page needs the API, so opening `site/index.html` as a file only shows a note to publish it first.

To try page changes on your own computer, run `python3 dev_server.py` and open http://127.0.0.1:8000. Sign in with any username and password. It serves `site/` with a fake API and made-up data that resets on restart; nothing reaches Azure.

A new database starts with `sql/01-install.sql` and `sql/02-workspace.sql`; the steps below upgrade an existing one. The zip files and the combined SQL script they mention are created by `python3 build.py` in `dist/`.

# Deploy the AIRPC database-backed portal

Use the existing **api-portal** Azure SQL database, **api-portal** Web App and **apipull** Netlify project. Update SQL first, deploy the Azure backend second, and publish the Netlify website last. The public address remains **https://airpc.my**.

The operator manages customers, individual staff logins, API connections and ERP pipeline settings. Saving a change writes to Azure SQL. Records that already exist are preserved. Empty lists stay empty. The Windows runner is a separate developer handoff.

## 1. Update the existing SQL database

Download `AIRPC-Azure-database-portal.zip` and extract a copy on your computer so you can open its SQL files. Keep the original ZIP for Cloud Shell.

1. In Azure Portal, open **SQL databases → api-portal → Query editor**. Confirm the server is **ninaos-dev-fat6qw25czney**. Sign in with the **database administrator** you used for the previous setup.
2. You already applied migrations 01 and 02. Open a **New query**, paste the complete contents of **sql/03-identity.sql**, and click **Run**. Look for **Workspace identity ready**.
3. In a new query, run **sql/04-registry.sql**. Look for **Workspace registry ready**.
4. In a new query, run **sql/05-erp-setup.sql**. Look for **ERP setup and logs ready**.

If a migration reports an error, resolve that error and rerun that file before moving on. Each migration can be rerun. For the Azure portal, use the three individual files above. On a Mac, open each downloaded file in a plain-text editor, copy its entire contents, and paste into a new query. Click in the editor to clear any partial selection before clicking Run. Each file ends with `END CATCH;`. The combined script is for the command-line client `sqlcmd` with `-b` and `-d api-portal`. Leave the existing operator account and password in place.

## 2. Deploy the Azure backend

1. Open **Cloud Shell** from the Azure Portal toolbar and choose **Bash**. This is a separate terminal from the Web App's SSH console.
2. In **Manage files → Upload**, upload the original **AIRPC-Azure-database-portal.zip** to your Cloud Shell home folder.
3. Paste the following commands as a block. They extract a fresh working copy and target the existing Web App in **rg-ninamaju-dev-test**.

```bash
cd "$HOME" &&
airpc_release=$(mktemp -d "$HOME/airpc-release.XXXXXX") &&
unzip -q "$HOME/AIRPC-Azure-database-portal.zip" -d "$airpc_release" &&
cd "$airpc_release" &&
bash deploy.sh
```

The script checks the selected subscription and the Web App's exact Malaysia West hostname before changing anything in Azure. If Azure cannot find it, select the subscription that contains the Web App with `az account set --subscription "YOUR_SUBSCRIPTION_ID"`, then run `bash deploy.sh` from the extracted folder.

The script builds the Linux .NET 10 API, sets `AIRPC_SQL_SERVER`, `AIRPC_SQL_DATABASE` and `AIRPC_PUBLIC_ORIGIN=https://airpc.my`, and ZIP-deploys the compiled backend. It uses the Web App's existing managed identity to connect to SQL. It checks the new routes while App Service starts. Continue when it prints **Backend routes verified**.

For a build without an Azure deployment, use `bash deploy.sh --build-only`. It prints a new local ZIP path and needs access to restore any missing SDK or packages. When the direct Web App URL is intentionally restricted, `bash deploy.sh --skip-probe` deploys without the direct HTTP checks. Verify through the public domain in step 4.

## 3. Publish the Netlify website

1. Extract the **separate** download **AIRPC-Netlify-database-site.zip** on your computer.
2. Open the existing **apipull** project in Netlify and go to **Deploys**. In its manual deploy area, drag the extracted folder whose top level contains **index.html**, **_redirects**, and **_headers**. The HTML includes the site's JavaScript and CSS.
3. Wait for the deploy to show **Published**. Open **https://airpc.my**. The supplied Netlify rules forward `/api/*` to the Azure Web App. This update uses your existing domain and DNS records.

## 4. Verify sign-in and a real database read

In the same Cloud Shell release folder, run the following command. Enter the existing operator password at the hidden prompt.

```bash
python3 tests/verify-http.py https://airpc.my --username yctan
```

Look for **Verified role: operator**, counts for customers, staff, connections, pipelines and runs, and **Sign-out verified**. The tool signs in with an ordinary session, reads the SQL-backed workspace through Netlify, then signs out. With an existing pipeline it also reads its settings and log. A successful `/api/health` response alone only confirms that the web service is running.

Open **https://airpc.my** and sign in yourself. If the earlier setup created **NINAMAJU SDN. BHD.**, that customer is a real row from migration 02. A customer with no staff, connections, pipelines or runs shows empty sections. A database or authentication error produces an error message. **Ninamaju is a customer name. Each person signs in with their own username and password.**

## 5. Prepare a customer's workspace

| Portal page | What to enter |
| --- | --- |
| Customers | Select an existing customer or create one with its actual display name and a unique customer key. |
| Staff access | Select the customer, enter the person's name and unique username, and set their individual password. The operator can disable access and reset a password. Staff see only their customer's currently approved pipelines and those pipelines' run history. Withdrawing approval also hides that history from staff. |
| API connections | Select the customer and enter a connection name, HTTPS base URL and authentication method. Keep API keys, signed query parameters and passwords out of the URL. Your developer configures the credential on the runner. |
| Pipelines | Add a pipeline under the customer. Enter its name, optional description and optional API connection from the same customer. Select **ERP setup** to configure it. Approve it when staff should see it. |
| ERP setup | Choose **Check access** or **Sync data**. Under **Edit table catalogue**, enter real ERP table names and categories, then select which to sync. Set the date period and full-refresh option. **Advanced** holds the worker limit, chunk size, delays, recheck and delete settings, storage location, API host, region and service. The keychain service field holds a credential reference, never the credential itself. Click **Save settings** and reopen the setup to check it persisted. |
| Run history and logs | These show recorded activity from the database. Run and Stop remain unavailable until your developer connects the Windows runner. Approving a pipeline or saving settings creates no run. |

After setting up a real staff login, repeat the command in step 4 with that username. It verifies customer scope and checks that the staff account cannot read operator setup or raw logs when an approved pipeline is available.

## Developer handoff

Edit the frontend under `site/`. Run `python3 build.py` to regenerate the single-file HTML, both deployment archives, the three numbered SQL downloads, and the combined command-line SQL script in `dist/`. The build also updates the Web App’s copy of the HTML. The Netlify deployment uses three files at the archive root. Run `node --test tests/workspace.test.cjs` for the workspace adapter checks.

The frontend calls same-origin `/api/*` through the Netlify proxy. `backend/RegistryEndpoints.cs` contains the workspace read and management routes. `backend/ErpEndpoints.cs` and `sql/05-erp-setup.sql` define versioned settings, module catalogues and persisted logs. A save conflict means another operator saved a newer copy. Reload before making the change again.

Connect an authenticated worker on the Ninamaju Windows machine to the real ERP job. Have it resolve credential references, enforce customer and pipeline approval on dispatch, acknowledge run and stop requests, and persist actual state, timestamps and logs. Keep the runner unavailable until that integration is operational. Raw logs must omit credentials and customer secrets.

`tests/verify-db.sql` is a rollback-only migration and permission test for a **disposable** installation named `api-portal` before operator provisioning. Use `tests/verify-http.py` against the existing installation.

## If a check fails

- **Anonymous workspace returns HTML or 404.** Run `python3 tests/verify-http.py https://api-portal-fqbmfrdpb8erc6fg.malaysiawest-01.azurewebsites.net`. If this succeeds, check that the published Netlify folder contains the supplied `_redirects`. If this also fails, inspect the Azure deployment status and **Web App → Log stream**.
- **Sign-in succeeds and the workspace check reports a response-format error.** Run the current `tests/verify-http.py` with your username. It reports the JSON root type and the types of customers, staff, connections, pipelines and runs. If it reports an object with one or more arrays and the remaining collections missing or null, run `sql/repair-workspace-arrays.sql` as the administrator in the existing `api-portal` database. Look for **Workspace reader updated**, then rerun the check. For a different shape, use the field-type line to investigate which response the deployed API serves.
- **Health passes, but sign-in or workspace data fails.** Check the three SQL migration results, the Web App's managed identity, and its SQL firewall access. If SQL reports an IP-address refusal, compare it with the Web App's outbound IP addresses and your existing SQL firewall rules. Use the application log for the specific error.
- **The custom domain displays an Exabytes parking page or a certificate mismatch.** This request reached a different host. Check DNS resolution on that device before changing the application.

[Azure Cloud Shell guide](https://learn.microsoft.com/en-us/azure/cloud-shell/using-the-shell-window) · [Azure App Service ZIP deployment](https://learn.microsoft.com/en-us/azure/app-service/deploy-zip) · [Netlify deploys](https://docs.netlify.com/deploy/create-deploys/)
