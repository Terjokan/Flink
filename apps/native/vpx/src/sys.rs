// Made by bindgen from libvpx 1.17.0 (scripts/portable/vpx.sh); do not edit.

pub const VPX_ENCODER_ABI_VERSION: u32 = 39;
pub const VPX_FRAME_IS_KEY: u32 = 1;
pub const VPX_ERROR_RESILIENT_DEFAULT: u32 = 1;
pub const VPX_EFLAG_FORCE_KF: u32 = 1;
pub const VPX_DL_REALTIME: u32 = 1;
pub const VPX_DECODER_ABI_VERSION: u32 = 12;
pub const VPX_IMG_FMT_NONE: vpx_img_fmt = 0;
pub const VPX_IMG_FMT_YV12: vpx_img_fmt = 769;
pub const VPX_IMG_FMT_I420: vpx_img_fmt = 258;
pub const VPX_IMG_FMT_I422: vpx_img_fmt = 261;
pub const VPX_IMG_FMT_I444: vpx_img_fmt = 262;
pub const VPX_IMG_FMT_I440: vpx_img_fmt = 263;
pub const VPX_IMG_FMT_NV12: vpx_img_fmt = 265;
pub const VPX_IMG_FMT_I42016: vpx_img_fmt = 2306;
pub const VPX_IMG_FMT_I42216: vpx_img_fmt = 2309;
pub const VPX_IMG_FMT_I44416: vpx_img_fmt = 2310;
pub const VPX_IMG_FMT_I44016: vpx_img_fmt = 2311;
pub type vpx_img_fmt = ::core::ffi::c_uint;
pub use self::vpx_img_fmt as vpx_img_fmt_t;
pub const VPX_CS_UNKNOWN: vpx_color_space = 0;
pub const VPX_CS_BT_601: vpx_color_space = 1;
pub const VPX_CS_BT_709: vpx_color_space = 2;
pub const VPX_CS_SMPTE_170: vpx_color_space = 3;
pub const VPX_CS_SMPTE_240: vpx_color_space = 4;
pub const VPX_CS_BT_2020: vpx_color_space = 5;
pub const VPX_CS_RESERVED: vpx_color_space = 6;
pub const VPX_CS_SRGB: vpx_color_space = 7;
pub type vpx_color_space = ::core::ffi::c_uint;
pub use self::vpx_color_space as vpx_color_space_t;
pub const VPX_CR_STUDIO_RANGE: vpx_color_range = 0;
pub const VPX_CR_FULL_RANGE: vpx_color_range = 1;
pub type vpx_color_range = ::core::ffi::c_uint;
pub use self::vpx_color_range as vpx_color_range_t;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct vpx_image {
    pub fmt: vpx_img_fmt_t,
    pub cs: vpx_color_space_t,
    pub range: vpx_color_range_t,
    pub w: ::core::ffi::c_uint,
    pub h: ::core::ffi::c_uint,
    pub bit_depth: ::core::ffi::c_uint,
    pub d_w: ::core::ffi::c_uint,
    pub d_h: ::core::ffi::c_uint,
    pub r_w: ::core::ffi::c_uint,
    pub r_h: ::core::ffi::c_uint,
    pub x_chroma_shift: ::core::ffi::c_uint,
    pub y_chroma_shift: ::core::ffi::c_uint,
    pub planes: [*mut ::core::ffi::c_uchar; 4usize],
    pub stride: [::core::ffi::c_int; 4usize],
    pub bps: ::core::ffi::c_int,
    pub user_priv: *mut ::core::ffi::c_void,
    pub img_data: *mut ::core::ffi::c_uchar,
    pub img_data_owner: ::core::ffi::c_int,
    pub self_allocd: ::core::ffi::c_int,
    pub fb_priv: *mut ::core::ffi::c_void,
}
pub type vpx_image_t = vpx_image;
unsafe extern "C" {
    pub fn vpx_img_wrap(
        img: *mut vpx_image_t,
        fmt: vpx_img_fmt_t,
        d_w: ::core::ffi::c_uint,
        d_h: ::core::ffi::c_uint,
        stride_align: ::core::ffi::c_uint,
        img_data: *mut ::core::ffi::c_uchar,
    ) -> *mut vpx_image_t;
}
pub const VPX_CODEC_OK: vpx_codec_err_t = 0;
pub const VPX_CODEC_ERROR: vpx_codec_err_t = 1;
pub const VPX_CODEC_MEM_ERROR: vpx_codec_err_t = 2;
pub const VPX_CODEC_ABI_MISMATCH: vpx_codec_err_t = 3;
pub const VPX_CODEC_INCAPABLE: vpx_codec_err_t = 4;
pub const VPX_CODEC_UNSUP_BITSTREAM: vpx_codec_err_t = 5;
pub const VPX_CODEC_UNSUP_FEATURE: vpx_codec_err_t = 6;
pub const VPX_CODEC_CORRUPT_FRAME: vpx_codec_err_t = 7;
pub const VPX_CODEC_INVALID_PARAM: vpx_codec_err_t = 8;
pub const VPX_CODEC_LIST_END: vpx_codec_err_t = 9;
pub type vpx_codec_err_t = ::core::ffi::c_uint;
pub type vpx_codec_flags_t = ::core::ffi::c_long;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct vpx_codec_iface {
    _unused: [u8; 0],
}
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct vpx_codec_priv {
    _unused: [u8; 0],
}
pub type vpx_codec_priv_t = vpx_codec_priv;
pub type vpx_codec_iter_t = *const ::core::ffi::c_void;
#[repr(C)]
#[derive(Copy, Clone)]
pub struct vpx_codec_ctx {
    pub name: *const ::core::ffi::c_char,
    pub iface: *const vpx_codec_iface,
    pub err: vpx_codec_err_t,
    pub err_detail: *const ::core::ffi::c_char,
    pub init_flags: vpx_codec_flags_t,
    pub config: vpx_codec_ctx__bindgen_ty_1,
    pub priv_: *mut vpx_codec_priv_t,
}
#[repr(C)]
#[derive(Copy, Clone)]
pub union vpx_codec_ctx__bindgen_ty_1 {
    pub dec: *const vpx_codec_dec_cfg,
    pub enc: *const vpx_codec_enc_cfg,
    pub raw: *const ::core::ffi::c_void,
}
pub type vpx_codec_ctx_t = vpx_codec_ctx;
pub const VPX_BITS_8: vpx_bit_depth = 8;
pub const VPX_BITS_10: vpx_bit_depth = 10;
pub const VPX_BITS_12: vpx_bit_depth = 12;
pub type vpx_bit_depth = ::core::ffi::c_uint;
pub use self::vpx_bit_depth as vpx_bit_depth_t;
unsafe extern "C" {
    pub fn vpx_codec_destroy(ctx: *mut vpx_codec_ctx_t) -> vpx_codec_err_t;
}
unsafe extern "C" {
    pub fn vpx_codec_control_(
        ctx: *mut vpx_codec_ctx_t,
        ctrl_id: ::core::ffi::c_int,
        ...
    ) -> vpx_codec_err_t;
}
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct vpx_fixed_buf {
    pub buf: *mut ::core::ffi::c_void,
    pub sz: usize,
}
pub type vpx_fixed_buf_t = vpx_fixed_buf;
pub type vpx_codec_pts_t = i64;
pub type vpx_codec_frame_flags_t = u32;
pub type vpx_codec_er_flags_t = u32;
pub const VPX_CODEC_CX_FRAME_PKT: vpx_codec_cx_pkt_kind = 0;
pub const VPX_CODEC_STATS_PKT: vpx_codec_cx_pkt_kind = 1;
pub const VPX_CODEC_FPMB_STATS_PKT: vpx_codec_cx_pkt_kind = 2;
pub const VPX_CODEC_PSNR_PKT: vpx_codec_cx_pkt_kind = 3;
pub const VPX_CODEC_CUSTOM_PKT: vpx_codec_cx_pkt_kind = 256;
pub type vpx_codec_cx_pkt_kind = ::core::ffi::c_uint;
#[repr(C)]
#[derive(Copy, Clone)]
pub struct vpx_codec_cx_pkt {
    pub kind: vpx_codec_cx_pkt_kind,
    pub data: vpx_codec_cx_pkt__bindgen_ty_1,
}
#[repr(C)]
#[derive(Copy, Clone)]
pub union vpx_codec_cx_pkt__bindgen_ty_1 {
    pub frame: vpx_codec_cx_pkt__bindgen_ty_1__bindgen_ty_1,
    pub twopass_stats: vpx_fixed_buf_t,
    pub firstpass_mb_stats: vpx_fixed_buf_t,
    pub psnr: vpx_codec_cx_pkt__bindgen_ty_1_vpx_psnr_pkt,
    pub raw: vpx_fixed_buf_t,
    pub pad: [::core::ffi::c_char; 124usize],
}
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct vpx_codec_cx_pkt__bindgen_ty_1__bindgen_ty_1 {
    pub buf: *mut ::core::ffi::c_void,
    pub sz: usize,
    pub pts: vpx_codec_pts_t,
    pub duration: ::core::ffi::c_ulong,
    pub flags: vpx_codec_frame_flags_t,
    pub partition_id: ::core::ffi::c_int,
    pub width: [::core::ffi::c_uint; 5usize],
    pub height: [::core::ffi::c_uint; 5usize],
    pub spatial_layer_encoded: [u8; 5usize],
}
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct vpx_codec_cx_pkt__bindgen_ty_1_vpx_psnr_pkt {
    pub samples: [::core::ffi::c_uint; 4usize],
    pub sse: [u64; 4usize],
    pub psnr: [f64; 4usize],
    pub spatial_layer_id: ::core::ffi::c_int,
}
pub type vpx_codec_cx_pkt_t = vpx_codec_cx_pkt;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct vpx_rational {
    pub num: ::core::ffi::c_int,
    pub den: ::core::ffi::c_int,
}
pub type vpx_rational_t = vpx_rational;
pub const VPX_RC_ONE_PASS: vpx_enc_pass = 0;
pub const VPX_RC_FIRST_PASS: vpx_enc_pass = 1;
pub const VPX_RC_LAST_PASS: vpx_enc_pass = 2;
pub type vpx_enc_pass = ::core::ffi::c_uint;
pub const VPX_VBR: vpx_rc_mode = 0;
pub const VPX_CBR: vpx_rc_mode = 1;
pub const VPX_CQ: vpx_rc_mode = 2;
pub const VPX_Q: vpx_rc_mode = 3;
pub type vpx_rc_mode = ::core::ffi::c_uint;
pub const VPX_KF_FIXED: vpx_kf_mode = 0;
pub const VPX_KF_AUTO: vpx_kf_mode = 1;
pub const VPX_KF_DISABLED: vpx_kf_mode = 0;
pub type vpx_kf_mode = ::core::ffi::c_uint;
pub type vpx_enc_frame_flags_t = ::core::ffi::c_long;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct vpx_codec_enc_cfg {
    pub g_usage: ::core::ffi::c_uint,
    pub g_threads: ::core::ffi::c_uint,
    pub g_profile: ::core::ffi::c_uint,
    pub g_w: ::core::ffi::c_uint,
    pub g_h: ::core::ffi::c_uint,
    pub g_bit_depth: vpx_bit_depth_t,
    pub g_input_bit_depth: ::core::ffi::c_uint,
    pub g_timebase: vpx_rational,
    pub g_error_resilient: vpx_codec_er_flags_t,
    pub g_pass: vpx_enc_pass,
    pub g_lag_in_frames: ::core::ffi::c_uint,
    pub rc_dropframe_thresh: ::core::ffi::c_uint,
    pub rc_resize_allowed: ::core::ffi::c_uint,
    pub rc_scaled_width: ::core::ffi::c_uint,
    pub rc_scaled_height: ::core::ffi::c_uint,
    pub rc_resize_up_thresh: ::core::ffi::c_uint,
    pub rc_resize_down_thresh: ::core::ffi::c_uint,
    pub rc_end_usage: vpx_rc_mode,
    pub rc_twopass_stats_in: vpx_fixed_buf_t,
    pub rc_firstpass_mb_stats_in: vpx_fixed_buf_t,
    pub rc_target_bitrate: ::core::ffi::c_uint,
    pub rc_min_quantizer: ::core::ffi::c_uint,
    pub rc_max_quantizer: ::core::ffi::c_uint,
    pub rc_undershoot_pct: ::core::ffi::c_uint,
    pub rc_overshoot_pct: ::core::ffi::c_uint,
    pub rc_buf_sz: ::core::ffi::c_uint,
    pub rc_buf_initial_sz: ::core::ffi::c_uint,
    pub rc_buf_optimal_sz: ::core::ffi::c_uint,
    pub rc_2pass_vbr_bias_pct: ::core::ffi::c_uint,
    pub rc_2pass_vbr_minsection_pct: ::core::ffi::c_uint,
    pub rc_2pass_vbr_maxsection_pct: ::core::ffi::c_uint,
    pub rc_2pass_vbr_corpus_complexity: ::core::ffi::c_uint,
    pub kf_mode: vpx_kf_mode,
    pub kf_min_dist: ::core::ffi::c_uint,
    pub kf_max_dist: ::core::ffi::c_uint,
    pub ss_number_layers: ::core::ffi::c_uint,
    pub ss_enable_auto_alt_ref: [::core::ffi::c_int; 5usize],
    pub ss_target_bitrate: [::core::ffi::c_uint; 5usize],
    pub ts_number_layers: ::core::ffi::c_uint,
    pub ts_target_bitrate: [::core::ffi::c_uint; 5usize],
    pub ts_rate_decimator: [::core::ffi::c_uint; 5usize],
    pub ts_periodicity: ::core::ffi::c_uint,
    pub ts_layer_id: [::core::ffi::c_uint; 16usize],
    pub layer_target_bitrate: [::core::ffi::c_uint; 12usize],
    pub temporal_layering_mode: ::core::ffi::c_int,
    pub use_vizier_rc_params: ::core::ffi::c_int,
    pub active_wq_factor: vpx_rational_t,
    pub err_per_mb_factor: vpx_rational_t,
    pub sr_default_decay_limit: vpx_rational_t,
    pub sr_diff_factor: vpx_rational_t,
    pub kf_err_per_mb_factor: vpx_rational_t,
    pub kf_frame_min_boost_factor: vpx_rational_t,
    pub kf_frame_max_boost_first_factor: vpx_rational_t,
    pub kf_frame_max_boost_subs_factor: vpx_rational_t,
    pub kf_max_total_boost_factor: vpx_rational_t,
    pub gf_max_total_boost_factor: vpx_rational_t,
    pub gf_frame_max_boost_factor: vpx_rational_t,
    pub zm_factor: vpx_rational_t,
    pub rd_mult_inter_qp_fac: vpx_rational_t,
    pub rd_mult_arf_qp_fac: vpx_rational_t,
    pub rd_mult_key_qp_fac: vpx_rational_t,
}
pub type vpx_codec_enc_cfg_t = vpx_codec_enc_cfg;
unsafe extern "C" {
    pub fn vpx_codec_enc_init_ver(
        ctx: *mut vpx_codec_ctx_t,
        iface: *const vpx_codec_iface,
        cfg: *const vpx_codec_enc_cfg_t,
        flags: vpx_codec_flags_t,
        ver: ::core::ffi::c_int,
    ) -> vpx_codec_err_t;
}
unsafe extern "C" {
    pub fn vpx_codec_enc_config_default(
        iface: *const vpx_codec_iface,
        cfg: *mut vpx_codec_enc_cfg_t,
        usage: ::core::ffi::c_uint,
    ) -> vpx_codec_err_t;
}
unsafe extern "C" {
    pub fn vpx_codec_enc_config_set(
        ctx: *mut vpx_codec_ctx_t,
        cfg: *const vpx_codec_enc_cfg_t,
    ) -> vpx_codec_err_t;
}
pub type vpx_enc_deadline_t = ::core::ffi::c_ulong;
unsafe extern "C" {
    pub fn vpx_codec_encode(
        ctx: *mut vpx_codec_ctx_t,
        img: *const vpx_image_t,
        pts: vpx_codec_pts_t,
        duration: ::core::ffi::c_ulong,
        flags: vpx_enc_frame_flags_t,
        deadline: vpx_enc_deadline_t,
    ) -> vpx_codec_err_t;
}
unsafe extern "C" {
    pub fn vpx_codec_get_cx_data(
        ctx: *mut vpx_codec_ctx_t,
        iter: *mut vpx_codec_iter_t,
    ) -> *const vpx_codec_cx_pkt_t;
}
unsafe extern "C" {
    pub fn vpx_codec_vp8_cx() -> *const vpx_codec_iface;
}
pub const VP8E_SET_ROI_MAP: vp8e_enc_control_id = 8;
pub const VP8E_SET_ACTIVEMAP: vp8e_enc_control_id = 9;
pub const VP8E_SET_SCALEMODE: vp8e_enc_control_id = 11;
pub const VP8E_SET_CPUUSED: vp8e_enc_control_id = 13;
pub const VP8E_SET_ENABLEAUTOALTREF: vp8e_enc_control_id = 14;
pub const VP8E_SET_NOISE_SENSITIVITY: vp8e_enc_control_id = 15;
pub const VP8E_SET_SHARPNESS: vp8e_enc_control_id = 16;
pub const VP8E_SET_STATIC_THRESHOLD: vp8e_enc_control_id = 17;
pub const VP8E_SET_TOKEN_PARTITIONS: vp8e_enc_control_id = 18;
pub const VP8E_GET_LAST_QUANTIZER: vp8e_enc_control_id = 19;
pub const VP8E_GET_LAST_QUANTIZER_64: vp8e_enc_control_id = 20;
pub const VP8E_SET_ARNR_MAXFRAMES: vp8e_enc_control_id = 21;
pub const VP8E_SET_ARNR_STRENGTH: vp8e_enc_control_id = 22;
pub const VP8E_SET_ARNR_TYPE: vp8e_enc_control_id = 23;
pub const VP8E_SET_TUNING: vp8e_enc_control_id = 24;
pub const VP8E_SET_CQ_LEVEL: vp8e_enc_control_id = 25;
pub const VP8E_SET_MAX_INTRA_BITRATE_PCT: vp8e_enc_control_id = 26;
pub const VP8E_SET_FRAME_FLAGS: vp8e_enc_control_id = 27;
pub const VP9E_SET_MAX_INTER_BITRATE_PCT: vp8e_enc_control_id = 28;
pub const VP9E_SET_GF_CBR_BOOST_PCT: vp8e_enc_control_id = 29;
pub const VP8E_SET_TEMPORAL_LAYER_ID: vp8e_enc_control_id = 30;
pub const VP8E_SET_SCREEN_CONTENT_MODE: vp8e_enc_control_id = 31;
pub const VP9E_SET_LOSSLESS: vp8e_enc_control_id = 32;
pub const VP9E_SET_TILE_COLUMNS: vp8e_enc_control_id = 33;
pub const VP9E_SET_TILE_ROWS: vp8e_enc_control_id = 34;
pub const VP9E_SET_FRAME_PARALLEL_DECODING: vp8e_enc_control_id = 35;
pub const VP9E_SET_AQ_MODE: vp8e_enc_control_id = 36;
pub const VP9E_SET_FRAME_PERIODIC_BOOST: vp8e_enc_control_id = 37;
pub const VP9E_SET_NOISE_SENSITIVITY: vp8e_enc_control_id = 38;
pub const VP9E_SET_SVC: vp8e_enc_control_id = 39;
pub const VP9E_SET_ROI_MAP: vp8e_enc_control_id = 40;
pub const VP9E_SET_SVC_PARAMETERS: vp8e_enc_control_id = 41;
pub const VP9E_SET_SVC_LAYER_ID: vp8e_enc_control_id = 42;
pub const VP9E_SET_TUNE_CONTENT: vp8e_enc_control_id = 43;
pub const VP9E_GET_SVC_LAYER_ID: vp8e_enc_control_id = 44;
pub const VP9E_REGISTER_CX_CALLBACK: vp8e_enc_control_id = 45;
pub const VP9E_SET_COLOR_SPACE: vp8e_enc_control_id = 46;
pub const VP9E_SET_MIN_GF_INTERVAL: vp8e_enc_control_id = 48;
pub const VP9E_SET_MAX_GF_INTERVAL: vp8e_enc_control_id = 49;
pub const VP9E_GET_ACTIVEMAP: vp8e_enc_control_id = 50;
pub const VP9E_SET_COLOR_RANGE: vp8e_enc_control_id = 51;
pub const VP9E_SET_SVC_REF_FRAME_CONFIG: vp8e_enc_control_id = 52;
pub const VP9E_SET_RENDER_SIZE: vp8e_enc_control_id = 53;
pub const VP9E_SET_TARGET_LEVEL: vp8e_enc_control_id = 54;
pub const VP9E_SET_ROW_MT: vp8e_enc_control_id = 55;
pub const VP9E_GET_LEVEL: vp8e_enc_control_id = 56;
pub const VP9E_SET_ALT_REF_AQ: vp8e_enc_control_id = 57;
pub const VP8E_SET_GF_CBR_BOOST_PCT: vp8e_enc_control_id = 58;
pub const VP9E_ENABLE_MOTION_VECTOR_UNIT_TEST: vp8e_enc_control_id = 59;
pub const VP9E_SET_SVC_INTER_LAYER_PRED: vp8e_enc_control_id = 60;
pub const VP9E_SET_SVC_FRAME_DROP_LAYER: vp8e_enc_control_id = 61;
pub const VP9E_GET_SVC_REF_FRAME_CONFIG: vp8e_enc_control_id = 62;
pub const VP9E_SET_SVC_GF_TEMPORAL_REF: vp8e_enc_control_id = 63;
pub const VP9E_SET_SVC_SPATIAL_LAYER_SYNC: vp8e_enc_control_id = 64;
pub const VP9E_SET_TPL: vp8e_enc_control_id = 65;
pub const VP9E_SET_POSTENCODE_DROP: vp8e_enc_control_id = 66;
pub const VP9E_SET_DELTA_Q_UV: vp8e_enc_control_id = 67;
pub const VP9E_SET_DISABLE_OVERSHOOT_MAXQ_CBR: vp8e_enc_control_id = 68;
pub const VP9E_SET_DISABLE_LOOPFILTER: vp8e_enc_control_id = 69;
pub const VP9E_SET_EXTERNAL_RATE_CONTROL: vp8e_enc_control_id = 70;
pub const VP9E_SET_RTC_EXTERNAL_RATECTRL: vp8e_enc_control_id = 71;
pub const VP9E_GET_LOOPFILTER_LEVEL: vp8e_enc_control_id = 72;
pub const VP9E_GET_LAST_QUANTIZER_SVC_LAYERS: vp8e_enc_control_id = 73;
pub const VP8E_SET_RTC_EXTERNAL_RATECTRL: vp8e_enc_control_id = 74;
pub const VP9E_SET_QUANTIZER_ONE_PASS: vp8e_enc_control_id = 75;
pub const VP9E_SET_KEY_FRAME_FILTERING: vp8e_enc_control_id = 76;
pub const VP9E_SET_VALIDATE_HBD_INPUT: vp8e_enc_control_id = 77;
pub type vp8e_enc_control_id = ::core::ffi::c_uint;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct vpx_codec_dec_cfg {
    pub threads: ::core::ffi::c_uint,
    pub w: ::core::ffi::c_uint,
    pub h: ::core::ffi::c_uint,
}
pub type vpx_codec_dec_cfg_t = vpx_codec_dec_cfg;
unsafe extern "C" {
    pub fn vpx_codec_dec_init_ver(
        ctx: *mut vpx_codec_ctx_t,
        iface: *const vpx_codec_iface,
        cfg: *const vpx_codec_dec_cfg_t,
        flags: vpx_codec_flags_t,
        ver: ::core::ffi::c_int,
    ) -> vpx_codec_err_t;
}
unsafe extern "C" {
    pub fn vpx_codec_decode(
        ctx: *mut vpx_codec_ctx_t,
        data: *const u8,
        data_sz: ::core::ffi::c_uint,
        user_priv: *mut ::core::ffi::c_void,
        deadline: ::core::ffi::c_long,
    ) -> vpx_codec_err_t;
}
unsafe extern "C" {
    pub fn vpx_codec_get_frame(
        ctx: *mut vpx_codec_ctx_t,
        iter: *mut vpx_codec_iter_t,
    ) -> *mut vpx_image_t;
}
unsafe extern "C" {
    pub fn vpx_codec_vp8_dx() -> *const vpx_codec_iface;
}
