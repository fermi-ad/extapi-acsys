use async_graphql::InputObject;
use serde::Serialize;
use std::fmt;

#[derive(InputObject, Serialize)]
// At some point the scan parameters will be broken up by user level.
pub struct ScanParameters {
    // --- Required ---
    pub scanner: String,
    pub scan_id: Option<String>,
    pub scanner_location: String,
    pub position_start: f32,
    pub position_stop: f32,
    pub position_stepsize: f32,
    pub angle_start: f32,
    pub angle_stop: f32,
    pub angle_stepsize: f32,
    pub bin_quantity: i32,
    pub bin_length: i32,
    pub bin_stepsize: i32,
    pub bin_1_offset: i32,

    // --- Standard (optional) ---
    pub sample_duration: Option<i32>,
    pub background_subtraction_enabled: Option<bool>,
    pub background_subtraction_length: Option<i32>,
    pub background_subtraction_delay: Option<i32>,
    pub threshold_enabled: Option<bool>,
    pub threshold_percent: Option<f32>,
    pub bias_suppression_enabled: Option<bool>,
    pub bias_suppression_voltage: Option<f32>,
    pub signal_invert: Option<bool>,
    pub signal_polarity: Option<String>,
    pub user_comment: Option<String>,

    // --- Expert (optional) ---
    pub debug: Option<bool>,
    pub position_limit_in: Option<f32>,
    pub position_limit_out: Option<f32>,
    pub angle_limit_min: Option<f32>,
    pub angle_limit_max: Option<f32>,
    pub beam_energy: Option<f32>,
    pub device_length: Option<f32>,
    pub device_gap_effective: Option<f32>,
    pub device_gap_go: Option<f32>,
    pub speed_of_light: Option<i32>,
    pub electron_charge: Option<f32>,
    pub mass_proton: Option<f32>,
    pub mass_electron: Option<f32>,

    // --- Developer (optional) ---
    pub dev_enabled: Option<bool>,
    pub dev_value: Option<f32>,
    pub real_motion: Option<bool>,
    pub ao_stepping: Option<bool>,
    pub tol_plate_min_abs: Option<f32>,
    pub tol_plate_rel_frac: Option<f32>,
    pub tol_plate_fraq_req: Option<f32>,
    pub tol_min_pos_stepsize: Option<f32>,
    pub tol_min_ang_stepsize: Option<f32>,
    pub xrm_chan_top_plate: Option<i32>,
    pub xrm_chan_bot_plate: Option<i32>,
    pub motion_pos_tol: Option<f32>,
}
