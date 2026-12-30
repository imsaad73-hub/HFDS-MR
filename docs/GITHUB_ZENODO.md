# Publishing this code on GitHub and getting a Zenodo DOI

PeerJ Computer Science asks that code hosted on GitHub be archived with a DOI. Zenodo does this automatically for
every GitHub *release*, once the repository is switched on in Zenodo. **Switch it on before you make the release**:
Zenodo only archives releases created after the switch.

Account used below: `imsaad73-hub`; repository name: `HFDS-MR`. The manuscript already points to
`https://github.com/imsaad73-hub/HFDS-MR`; if you choose another name, change the manuscript too.

## 1. Create the empty repository on GitHub
1. Sign in at https://github.com and open https://github.com/new.
2. Owner `imsaad73-hub`, repository name `HFDS-MR`, description
   "Hadoop MapReduce reference implementation of HFDS-MR (fraud detection)".
3. Visibility **Public** (Zenodo archives public repositories only).
4. Leave "Add a README", ".gitignore" and "license" **unticked**: the package already has them.
5. Click **Create repository**.

## 2. Upload the code
Unzip `HFDS-MR_code_v1.1.0.zip`; you get a folder `HFDS-MR`. Then use one of these.

**A. Command line (git installed)**
```bash
cd HFDS-MR
git init
git add .
git commit -m "HFDS-MR reference implementation v1.1.0"
git branch -M main
git remote add origin https://github.com/imsaad73-hub/HFDS-MR.git
git push -u origin main
```
When git asks for a password, GitHub needs a *personal access token*, not your account password:
GitHub > Settings > Developer settings > Personal access tokens > Fine-grained tokens > Generate new token,
repository access "Only select repositories: HFDS-MR", permission Contents: Read and write. Paste the token when asked.

**B. GitHub Desktop (no command line)**: File > Add local repository > choose the `HFDS-MR` folder > "create a
repository" > Publish repository (untick "Keep this code private").

**C. Browser upload**: on the new repository page click "uploading an existing file" and drag the *contents* of the
folder. Check afterwards that the hidden files `.zenodo.json` and `.gitignore` were uploaded too (some file pickers
hide files that start with a dot); if not, create them with "Add file > Create new file" and paste their contents.

Check on GitHub that you see README.md, LICENSE, CITATION.cff, .zenodo.json and the folders mapreduce/, training/, ...

## 3. Connect Zenodo to GitHub
1. Open https://zenodo.org, click **Log in** and choose **Log in with GitHub** (or log in, then link GitHub under
   your account settings). Authorize Zenodo.
2. Open https://zenodo.org/account/settings/github/ (user menu > GitHub).
3. Click **Sync now** so the list shows `imsaad73-hub/HFDS-MR`.
4. Switch the toggle next to `imsaad73-hub/HFDS-MR` to **On**.

## 4. (Recommended first) run the experiments and commit the results
The DOI should point to the exact code and results the paper reports. After scripts 06 to 09 have finished on the
cluster for both datasets:
```bash
git add work/results work/paper_numbers.md
git commit -m "Results of the 30-seed runs reported in the manuscript"
git push
```
If you need a DOI for submission before the runs are done, release v1.1.0 now and release v1.2.0 with the results
later. Both versions sit under one "concept" DOI, and the manuscript then cites the version that has the results.

## 5. Make the release (this creates the DOI)
1. On GitHub open the repository > **Releases** (right-hand side) > **Create a new release**.
2. **Choose a tag** > type `v1.1.0` > "Create new tag: v1.1.0 on publish". Target: `main`.
3. Release title: `HFDS-MR v1.1.0`. Description: paste the v1.1.0 section of CHANGES.md.
4. Click **Publish release**.
5. Wait 1 to 5 minutes, then reload https://zenodo.org/account/settings/github/. The repository row now shows a DOI
   badge. Click it to open the Zenodo record.

Zenodo takes title, authors, licence and keywords from `.zenodo.json` (it is used in preference to CITATION.cff).

## 6. Which DOI to use
The Zenodo record shows two DOIs:
* **Version DOI** (e.g. `10.5281/zenodo.1234567`): this exact release. **Cite this one in the paper.**
* **Concept DOI** (listed under "Versions" > "Cite all versions"): always resolves to the newest version.

## 7. Put the DOI where it belongs
1. Manuscript, section "Data and code availability": replace the yellow `https://doi.org/10.5281/zenodo.XXXXXXX`
   with the version DOI and remove the highlight.
2. PeerJ submission system: give the same DOI in the data/code availability field, and the GitHub URL.
3. README.md: add the badge Zenodo shows on the record page (Markdown snippet under "Export" / the DOI badge).
4. CITATION.cff: add the line `doi: 10.5281/zenodo.1234567` (with your number), commit and push.
   This does not change the archived release; it only helps people who cite from GitHub.

## 8. Optional, on the Zenodo record (Edit > Publish)
* Add each author's ORCID.
* After acceptance, add "Related works": *is supplement to* the article DOI.

## Common problems
* No DOI after 10 minutes: the toggle was switched on after the release. Switch it on, then publish a new release
  (e.g. `v1.1.1`); Zenodo never archives a release retroactively.
* Error "repository is private": make it public (Settings > General > Danger Zone > Change visibility).
* Wrong authors on Zenodo: correct `.zenodo.json`, push, and make a new release; or edit the record on Zenodo.
