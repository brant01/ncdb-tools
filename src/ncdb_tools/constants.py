"""Constants and configuration for NCDB Tools.

This module contains variable type definitions, column names, and other
constants used throughout the package.
"""


# =============================================================================
# File Patterns and Data Specifications
# =============================================================================

DATA_FILE_PATTERN = "NCDBPUF_*.dat"
PARQUET_EXTENSION = ".parquet"

# Fixed-width layout of the most recent PUF release supported (2024 PUF).
# Reference only: ingest derives the record length from the release's SAS
# file, because the layout changes between PUF years (2021 PUF: 1032 / 338).
NCDB_RECORD_LENGTH = 1095
NCDB_COLUMN_COUNT = 346

# =============================================================================
# Variables That Must Remain Strings
# =============================================================================

# Identifiers and codes that look numeric but are categorical
STRING_VARIABLES: set[str] = {
    # Identifiers
    "PUF_CASE_ID",
    "PUF_FACILITY_ID",
    # Year fields (categorical, not continuous)
    "YEAR_OF_DIAGNOSIS",
    # Geographic codes
    "ZIP",
    "FACILITY_TYPE_CD",
    "FACILITY_LOCATION_CD",
}

# Cancer classification codes - ICD-O-3 codes that must remain strings
SITE_COLUMNS: list[str] = [
    "PRIMARY_SITE",
]

HISTOLOGY_COLUMNS: list[str] = [
    "HISTOLOGY",
    "HISTOLOGY_ICDO3",
    "BEHAVIOR",
]

# Other categorical codes
CLASSIFICATION_COLUMNS: list[str] = [
    "LATERALITY",
    "CLASS_OF_CASE",
    "SEQUENCE_NUMBER",
]

# All columns that should never be converted to numeric
NEVER_NUMERIC: set[str] = (
    STRING_VARIABLES
    | set(SITE_COLUMNS)
    | set(HISTOLOGY_COLUMNS)
    | set(CLASSIFICATION_COLUMNS)
)

# Backward compatibility alias
NEVER_NUMERIC_COLUMNS = NEVER_NUMERIC

# =============================================================================
# Standard Column Names
# =============================================================================

YEAR_COLUMN = "YEAR_OF_DIAGNOSIS"
PRIMARY_SITE_COLUMN = "PRIMARY_SITE"
HISTOLOGY_COLUMN = "HISTOLOGY"
VITAL_STATUS_COLUMN = "PUF_VITAL_STATUS"

# =============================================================================
# Age Field Handling
# =============================================================================

AGE_FIELD: str = "AGE"
AGE_AS_INT_FIELD: str = "AGE_AS_INT"
AGE_IS_90_PLUS_FIELD: str = "AGE_IS_90_PLUS"

# =============================================================================
# Derived Column Names (created during transformation)
# =============================================================================

SITE_GROUP_FIELD: str = "SITE_GROUP"
HISTOLOGY_GROUP_FIELD: str = "HISTOLOGY_GROUP"

# =============================================================================
# Column Groups for Convenience
# =============================================================================

DEMOGRAPHIC_COLUMNS: list[str] = [
    "PUF_CASE_ID",
    "AGE",
    "SEX",
    "RACE",
    "SPANISH_HISPANIC_ORIGIN",
    "INSURANCE_STATUS",
    "CDCC_TOTAL_BEST",
    "MED_INC_QUAR_00",
    "NO_HSD_QUAR_00",
    "UR_CD_03",
    "MED_INC_QUAR_12",
    "NO_HSD_QUAR_12",
    "UR_CD_13",
    "MED_INC_QUAR_2016",
    "NO_HSD_QUAR_2016",
    "MED_INC_QUAR_2020",
    "NO_HSD_QUAR_2020",
    "CROWFLY",
]

TREATMENT_COLUMNS: list[str] = [
    "RX_SUMM_SURG_PRIM_SITE",
    "RX_SUMM_CHEMO",
    "RX_SUMM_HORMONE",
    "RX_SUMM_IMMUNOTHERAPY",
    "RX_SUMM_TRNSPLNT_ENDO",
    "RX_SUMM_SYSTEMIC_SUR_SEQ",
    "RX_SUMM_TREATMENT_STATUS",
    "RX_SUMM_SCOPE_REG_LN_SUR",
    "RX_SUMM_SURG_OTH_REGDIS",
    "RX_SUMM_SURGICAL_MARGINS",
    "RAD_LOCATION_OF_RX",
    "RX_SUMM_SURGRAD_SEQ",
    "RAD_ELAPSED_RX_DAYS",
    "REASON_FOR_NO_RADIATION",
    "REASON_FOR_NO_SURGERY",
]

OUTCOME_COLUMNS: list[str] = [
    "PUF_VITAL_STATUS",
    "DX_LASTCONTACT_DEATH_MONTHS",
    "PUF_30_DAY_MORT_CD",
    "PUF_90_DAY_MORT_CD",
    "READM_HOSP_30_DAYS",
    "PALLIATIVE_CARE",
]

# =============================================================================
# Tumor Types (from NCDB file naming convention)
# =============================================================================

TUMOR_TYPES: list[str] = [
    "BoneJont",
    "Brain",
    "CNS",
    "EyeOrbit",
    "GumOtMth",
    "HodgExtr",
    "HodgNdal",
    "Hypophar",
    "Kaposi",
    "Langerhans",
    "Larynx",
    "Lip",
    "Melanoma",
    "MouthFlr",
    "Nasal",
    "Nasophar",
    "NHLExtr",
    "NHLNdal",
    "Orophary",
    "OtEndocr",
    "OtSkin",
    "Pharynx",
    "SalivGld",
    "SoftTiss",
    "Thyroid",
    "Tongue",
    "Tonsil",
]

# =============================================================================
# Site Groups: ICD-O-3 topography categories used for SITE_GROUP
# =============================================================================

SITE_GROUPS: dict[str, list[str]] = {
    # Lip, oral cavity, salivary glands, pharynx, nasal cavity and middle ear,
    # paranasal sinuses, larynx
    "Head and Neck": [
        *[f"C{i:02d}" for i in range(0, 15)],
        "C30",
        "C31",
        "C32",
    ],
    "Esophagus": ["C15"],
    "Stomach": ["C16"],
    "Small Intestine": ["C17"],
    "Colon": ["C18"],
    "Rectum": ["C19", "C20"],
    "Anus": ["C21"],
    "Liver": ["C22"],
    "Biliary": ["C23", "C24"],
    "Pancreas": ["C25"],
    "Lung": ["C33", "C34"],
    "Thymus": ["C37"],
    "Bone": ["C40", "C41"],
    "Blood and Bone Marrow": ["C42"],
    # Melanoma is a histology, not a site: combine with HISTOLOGY_GROUP
    "Skin": ["C44"],
    "Soft Tissue": ["C47", "C49"],
    "Breast": ["C50"],
    "Gynecologic": ["C51", "C52", "C53", "C54", "C55", "C56", "C57", "C58"],
    "Prostate": ["C61"],
    "Kidney": ["C64", "C65"],
    "Bladder": ["C67"],
    "Eye and Orbit": ["C69"],
    "Brain/CNS": ["C70", "C71", "C72"],
    "Thyroid": ["C73"],
    # Adrenal, pituitary, pineal, parathyroid, paraganglia
    "Other Endocrine": ["C74", "C75"],
    "Lymph Node": ["C77"],
}

# =============================================================================
# Histology Groups: SEER "Histology recode - broad groupings"
# https://seer.cancer.gov/data-software/documentation/seerstat/
# (first code, last code, name). They ignore behavior, so each group can hold
# benign, borderline, in situ and invasive tumors.
# =============================================================================

HISTOLOGY_GROUPS: list[tuple[int, int, str]] = [
    (8000, 8009, "Unspecified Neoplasms"),
    (8010, 8049, "Epithelial Neoplasms, NOS"),
    (8050, 8089, "Squamous Cell Neoplasms"),
    (8090, 8119, "Basal Cell Neoplasms"),
    (8120, 8139, "Transitional Cell Papillomas and Carcinomas"),
    (8140, 8389, "Adenomas and Adenocarcinomas"),
    (8390, 8429, "Adnexal and Skin Appendage Neoplasms"),
    (8430, 8439, "Mucoepidermoid Neoplasms"),
    (8440, 8499, "Cystic, Mucinous and Serous Neoplasms"),
    (8500, 8549, "Ductal and Lobular Neoplasms"),
    (8550, 8559, "Acinar Cell Neoplasms"),
    (8560, 8579, "Complex Epithelial Neoplasms"),
    (8580, 8589, "Thymic Epithelial Neoplasms"),
    (8590, 8679, "Specialized Gonadal Neoplasms"),
    (8680, 8719, "Paragangliomas and Glomus Tumors"),
    (8720, 8799, "Nevi and Melanomas"),
    (8800, 8809, "Soft Tissue Tumors and Sarcomas, NOS"),
    (8810, 8839, "Fibromatous Neoplasms"),
    (8840, 8849, "Myxomatous Neoplasms"),
    (8850, 8889, "Lipomatous Neoplasms"),
    (8890, 8929, "Myomatous Neoplasms"),
    (8930, 8999, "Complex Mixed and Stromal Neoplasms"),
    (9000, 9039, "Fibroepithelial Neoplasms"),
    (9040, 9049, "Synovial-like Neoplasms"),
    (9050, 9059, "Mesothelial Neoplasms"),
    (9060, 9099, "Germ Cell Neoplasms"),
    (9100, 9109, "Trophoblastic Neoplasms"),
    (9110, 9119, "Mesonephromas"),
    (9120, 9169, "Blood Vessel Tumors"),
    (9170, 9179, "Lymphatic Vessel Tumors"),
    (9180, 9249, "Osseous and Chondromatous Neoplasms"),
    (9250, 9259, "Giant Cell Tumors"),
    (9260, 9269, "Miscellaneous Bone Tumors"),
    (9270, 9349, "Odontogenic Tumors"),
    (9350, 9379, "Miscellaneous Tumors"),
    (9380, 9489, "Gliomas"),
    (9490, 9529, "Neuroepitheliomatous Neoplasms"),
    (9530, 9539, "Meningiomas"),
    (9540, 9579, "Nerve Sheath Tumors"),
    (9580, 9589, "Granular Cell Tumors and Alveolar Soft Part Sarcomas"),
    (9590, 9599, "Malignant Lymphomas, NOS or Diffuse"),
    (9650, 9669, "Hodgkin Lymphomas"),
    (9670, 9699, "NHL - Mature B-cell"),
    (9700, 9719, "NHL - Mature T and NK-cell"),
    (9720, 9729, "NHL - Precursor Cell Lymphoblastic"),
    (9730, 9739, "Plasma Cell Tumors"),
    (9740, 9749, "Mast Cell Tumors"),
    (9750, 9759, "Histiocytes and Accessory Lymphoid Cells"),
    (9760, 9769, "Immunoproliferative Diseases"),
    (9800, 9809, "Leukemias, NOS"),
    (9820, 9839, "Lymphoid Leukemias"),
    (9840, 9939, "Myeloid Leukemias"),
    (9940, 9949, "Other Leukemias"),
    (9950, 9969, "Chronic Myeloproliferative Disorders"),
    (9970, 9979, "Other Hematologic Disorders"),
    (9980, 9989, "Myelodysplastic Syndrome"),
]
