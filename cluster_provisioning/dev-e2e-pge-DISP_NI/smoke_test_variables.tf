# k, m, number of k-sets and PGE simulation mode of the DISP-NI smoke test's historical walk, passed to
# run_smoke_test.sh through smoke_test_inputs.config. variables.tf is shared with the dev venue, so these
# live here.
variable "disp_ni_smoke_k" {
  type    = number
  default = 5
}

variable "disp_ni_smoke_m" {
  type    = number
  default = 3
}

variable "disp_ni_smoke_k_sets" {
  type    = number
  default = 5
}

# true runs the walk without the PGE: each SCIFLO_L3_DISP_NI_hist or SCIFLO_L3_DISP_NI job writes the outputs the PGE would for its inputs
variable "disp_ni_smoke_pge_sim_mode" {
  type    = bool
  default = false
}

# true also tests forward processing: gslc_catalog_ingest, the k-cycle evaluator and SCIFLO_L3_DISP_NI over GSLCs
# that come after the frame database's last date, with the leftover dates handed over from the historical walk
variable "disp_ni_smoke_forward" {
  type    = bool
  default = false
}

# The CMR collection the smoke test takes its GSLCs from. run_smoke_test.sh sets DISP_NI.GSLC_COLLECTION to it for its
# run and restores settings.yaml afterward. Validated, as in production, unless the test needs more data than NISAR's
# validated record has (frame 26410 has 52 provisional GSLCs and a few validated ones, and the test wants 25 or more
# dates per frame): then NISAR_L2_GSLC_PROVISIONAL_V1.
variable "disp_ni_smoke_gslc_collection" {
  type    = string
  default = "NISAR_L2_GSLC_V1"

  validation {
    condition     = contains(["NISAR_L2_GSLC_V1", "NISAR_L2_GSLC_PROVISIONAL_V1"], var.disp_ni_smoke_gslc_collection)
    error_message = "disp_ni_smoke_gslc_collection must be NISAR_L2_GSLC_V1 or NISAR_L2_GSLC_PROVISIONAL_V1"
  }
}
