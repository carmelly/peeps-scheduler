# Availability form builder

An Apps Script project that creates the monthly availability form from a spec. `peeps-scheduler build-form` writes the spec; this script turns it into a Google Form, with the response-count cap on the vote and the link to the master response Sheet, which the Forms REST API cannot set.

## Files

- `form_builder.js`: `buildForm()` creates the form from `FORM_SPEC`; `dumpForm(formId)` logs an existing form as a spec, to copy its wording. The editor's Run button passes no argument, so add a wrapper that holds the id, for example `function runDump() { dumpForm('<form id>'); }`, and run that. `dumpForm` does not read validation rules (the vote cap) or the bounds of a scale; take those from the config.
- `appsscript.json`: the manifest. Scopes are inferred at the first run.
- `form_spec.js`: the spec of the current month, written by `build-form`. Ignored by git.
- `.clasp.json`: the binding to the script project. Ignored by git, because it names a personal project.

## One-time setup

1. Create a project at [script.google.com](https://script.google.com) and note its script id (Project settings).
2. Turn on the Apps Script API at [script.google.com/home/usersettings](https://script.google.com/home/usersettings).
3. In the sandbox: `npm install -g @google/clasp`, then `clasp login --no-localhost` (it prints a URL to open in a browser; paste the code back).
4. `cd scripts/apps-script`, then `clasp clone-script <script id>`; delete the cloned `Code.js`, the empty default of a new project. The files from git stay.

## Each month

1. Write the period's `period_config.json` with `events`, and `topics` or `future_topics` when the month has them.
2. From the repository root: `peeps-scheduler build-form --period-folder <YYYY-MM>`.
3. `cd scripts/apps-script`, then `clasp push`.
4. In the editor, run `buildForm()`. The log shows the published and the edit URL.
5. Open the form once. In Settings, then Responses, set "Send responders a copy of their response" to Always; Apps Script has no method for it. The script already sets email collection to "Responder input" and allows response editing. Check the vote cap and the Sheet link too.

If clasp cannot log in (its default OAuth client stops on 2027-03-01), paste the content of `form_spec.js` into the editor as a new script file named `form_spec` instead of `clasp push`. Replace `form_builder` too when it changed.
