"""The smoke test chooses the GSLC collection and leaves the shipped one alone.

DISP-NI ships on the validated GSLC collection and never mixes it with provisional. The smoke test needs more dates
per frame than NISAR's validated record has, so run_smoke_test.sh sets DISP_NI.GSLC_COLLECTION to what the venue's
disp_ni_smoke_gslc_collection says, and its restore puts settings.yaml back as shipped. These tests run the script's
own edit and check lines, with the shell and the shipped settings.yaml, and check the Terraform and Jenkins wiring.
"""

import re
import shutil
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).parents[3]
SMOKE = REPO / "cluster_provisioning" / "dev-e2e-pge-DISP_NI"
SCRIPT = (SMOKE / "run_smoke_test.sh").read_text()
VALIDATED, PROVISIONAL = "NISAR_L2_GSLC_V1", "NISAR_L2_GSLC_PROVISIONAL_V1"

# The script's own lines: the edit and the check that it took, cut out of the script rather than copied here
EDIT_LINE = next(line for line in SCRIPT.splitlines() if line.startswith('sed -i "/^DISP_NI:/,/^[A-Za-z]/s|^\\([[:space:]]*\\)GSLC_COLLECTION:'))
# The check is the grep and the two-line error block that follows it, up to the closing brace and nothing after it
_lines = SCRIPT.splitlines()
_start = next(i for i, line in enumerate(_lines) if line.startswith('grep -qE "^[[:space:]]+GSLC_COLLECTION:'))
_end = next(i for i in range(_start, len(_lines)) if _lines[i].endswith("exit 1; }"))
CHECK = "\n".join(_lines[_start:_end + 1]) + "\n"

# The cluster's sed is GNU; macOS's is BSD, which reads -i differently
SED = shutil.which("gsed") or shutil.which("sed")
IS_GNU_SED = subprocess.run([SED, "--version"], capture_output=True).returncode == 0
needs_gnu_sed = pytest.mark.skipif(not IS_GNU_SED, reason="the script runs under GNU sed on Mozart; this sed is BSD")


def run_script_edit(tmp_path, collection):
    settings = tmp_path / "settings.yaml"
    shutil.copy(REPO / "conf" / "settings.yaml", settings)
    script = f'SETTINGS={settings}\nGSLC_COLLECTION={collection}\n{EDIT_LINE.replace("sed -i", f"{SED} -i")}\n{CHECK}'
    result = subprocess.run(["bash", "-c", script], capture_output=True, text=True)
    return result, settings


@needs_gnu_sed
@pytest.mark.parametrize("collection", [PROVISIONAL, VALIDATED])
def test_the_script_sets_the_collection_in_the_disp_ni_block_and_nothing_else(tmp_path, collection):
    result, settings = run_script_edit(tmp_path, collection)

    assert result.returncode == 0, result.stderr
    shipped = (REPO / "conf" / "settings.yaml").read_text().splitlines()
    edited = settings.read_text().splitlines()
    changed = [(a, b) for a, b in zip(shipped, edited) if a != b]
    assert len(shipped) == len(edited)
    assert changed in ([], [(f'  GSLC_COLLECTION: "{VALIDATED}"', f'  GSLC_COLLECTION: "{PROVISIONAL}"')])
    assert (changed == []) == (collection == VALIDATED)


@needs_gnu_sed
def test_the_script_stops_when_the_collection_line_is_missing(tmp_path):
    settings = tmp_path / "settings.yaml"
    shipped = (REPO / "conf" / "settings.yaml").read_text()
    settings.write_text("\n".join(line for line in shipped.splitlines() if not line.strip().startswith("GSLC_COLLECTION:")))
    script = f'SETTINGS={settings}\nGSLC_COLLECTION={PROVISIONAL}\n{EDIT_LINE.replace("sed -i", f"{SED} -i")}\n{CHECK}'

    result = subprocess.run(["bash", "-c", script], capture_output=True, text=True)

    assert result.returncode == 1
    assert "could not set DISP_NI.GSLC_COLLECTION" in result.stderr


def test_the_pieces_the_tests_run_are_only_the_edit_and_its_check():
    # They run in a shell, so they must not reach past the edit: no aws, fab, sds or job starts
    assert EDIT_LINE.count("\n") == 0
    assert len(CHECK.splitlines()) == 2
    for command in ("aws ", "fab ", "sds ", "nohup", "pcm_batch", "python "):
        assert command not in EDIT_LINE + CHECK


def test_the_script_reads_the_collection_from_the_config_and_defaults_to_validated():
    assert f"GSLC_COLLECTION=${{disp_ni_smoke_gslc_collection:-{VALIDATED}}}" in SCRIPT


def test_the_script_restores_the_shipped_settings_it_edited():
    # The edit happens after the backup and the restore moves the backup back, as for the simulation mode
    assert SCRIPT.index("cp ${SETTINGS} ${SETTINGS}.bak") < SCRIPT.index(EDIT_LINE) < SCRIPT.index("mv ${SETTINGS}.bak ${SETTINGS}")


def test_the_collection_is_set_before_the_walker_starts_and_shipped():
    assert SCRIPT.index(EDIT_LINE) < SCRIPT.index("sds ship") < SCRIPT.index("run_disp_ni_historical_processing.py --sleep-secs")


def test_the_terraform_variable_defaults_to_validated_and_refuses_other_names():
    variables = (SMOKE / "smoke_test_variables.tf").read_text()
    block = variables[variables.index('variable "disp_ni_smoke_gslc_collection"'):]

    assert f'default = "{VALIDATED}"' in block
    assert re.search(rf'contains\(\["{VALIDATED}", "{PROVISIONAL}"\]', block)


def test_the_terraform_variable_reaches_the_smoke_test_config_on_mozart():
    # Terraform aligns the equals signs in a column, so the spacing varies
    assert re.search(r"disp_ni_smoke_gslc_collection\s+= var\.disp_ni_smoke_gslc_collection", (SMOKE / "main.tf").read_text())
    common = REPO / "cluster_provisioning" / "modules" / "common"
    assert 'variable "disp_ni_smoke_gslc_collection"' in (common / "variables.tf").read_text()
    assert "disp_ni_smoke_gslc_collection=${var.disp_ni_smoke_gslc_collection}" in (common / "mozart.tf").read_text()


def test_jenkins_offers_validated_first_and_passes_the_choice_on():
    jenkinsfile = (SMOKE / "Jenkinsfile").read_text()

    # Validated first, so it is the default until a build picks the other (the form remembers the last run)
    assert f"lastFirst('DISP_NI_SMOKE_GSLC_COLLECTION', ['{VALIDATED}', '{PROVISIONAL}'])" in jenkinsfile
    assert 'disp_ni_smoke_gslc_collection = "${params.DISP_NI_SMOKE_GSLC_COLLECTION}"' in jenkinsfile
