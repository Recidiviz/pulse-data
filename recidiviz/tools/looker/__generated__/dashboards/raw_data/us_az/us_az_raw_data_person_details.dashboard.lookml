# This file was automatically generated using a pulse-data script.
# To regenerate, see `recidiviz/tools/looker/raw_data/person_details_dashboard_generator.py`.

- dashboard: us_az_raw_data_person_details
  title: Arizona Raw Data Person Details
  description: For examining individuals in US_AZ's raw data tables
  layout: newspaper
  load_configuration: wait

  filters:
  - name: View Type
    title: View Type
    type: field_filter
    default_value: raw^_data^_up^_to^_date^_views
    allow_multiple_values: false
    required: true
    ui_config: 
      type: dropdown_menu
      display: inline
    model: "@{model_name}"
    explore: us_az_raw_data
    field: us_az_PERSON.view_type

  - name: US_AZ_PERSON_ID
    title: US_AZ_PERSON_ID
    type: field_filter
    default_value: ""
    allow_multiple_values: true
    required: false
    ui_config: 
      type: tag_list
      display: popover
    model: "@{model_name}"
    explore: us_az_raw_data
    field: us_az_PERSON.PERSON_ID

  elements:
  - name: PERSON
    title: PERSON
    explore: us_az_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_az_PERSON.primary_key,
      us_az_PERSON.PERSON_ID,
      us_az_PERSON.PERSON_TYPE_ID,
      us_az_PERSON.FIRST_NAME,
      us_az_PERSON.MIDDLE_NAME,
      us_az_PERSON.SURNAME,
      us_az_PERSON.DATE_OF_BIRTH__raw,
      us_az_PERSON.GENDER,
      us_az_PERSON.TITLE,
      us_az_PERSON.SUFFIX,
      us_az_PERSON.CHANGE_ID,
      us_az_PERSON.NO_NAME_PROVIDED,
      us_az_PERSON.RESTRICTED_OWNER,
      us_az_PERSON.DOB_UNKNOWN,
      us_az_PERSON.PERSON_TYPE_OTHER,
      us_az_PERSON.DOC_FACILITY_ID,
      us_az_PERSON.HOUSING_STATUS_ID,
      us_az_PERSON.DATE_STATUS_CHANGED,
      us_az_PERSON.OFFICE_LOCATION_ID,
      us_az_PERSON.MAIDEN_NAME,
      us_az_PERSON.IS_MERGED,
      us_az_PERSON.STATUS_ID,
      us_az_PERSON.ADC_NUMBER,
      us_az_PERSON.CREATE_USERID,
      us_az_PERSON.CREATE_DTM__raw,
      us_az_PERSON.UPDT_USERID,
      us_az_PERSON.UPDT_DTM__raw,
      us_az_PERSON.DOC_UNIT_ID,
      us_az_PERSON.DONOT_REHIRE_FLAG,
      us_az_PERSON.file_id,
      us_az_PERSON.is_deleted]
    sorts: [us_az_PERSON.DATE_OF_BIRTH__raw]
    note_display: hover
    note_text: "A master table of people involved with ADCRR. Includes residents, parole and probation clients, staff members, visitors to ADCRR facilities, and possibly some judges."
    listen: 
      View Type: us_az_PERSON.view_type
      US_AZ_PERSON_ID: us_az_PERSON.PERSON_ID
    row: 0
    col: 0
    width: 24
    height: 6

  - name: DEMOGRAPHICS
    title: DEMOGRAPHICS
    explore: us_az_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_az_DEMOGRAPHICS.primary_key,
      us_az_DEMOGRAPHICS.DEMOGRAPHIC_ID,
      us_az_DEMOGRAPHICS.PERSON_ID,
      us_az_DEMOGRAPHICS.RACE,
      us_az_DEMOGRAPHICS.SKINTONE,
      us_az_DEMOGRAPHICS.HEIGHT_FT,
      us_az_DEMOGRAPHICS.HEIGHT_INCH,
      us_az_DEMOGRAPHICS.WEIGHT_LBS,
      us_az_DEMOGRAPHICS.EYE_COLOUR,
      us_az_DEMOGRAPHICS.HAIR_COLOUR,
      us_az_DEMOGRAPHICS.HAIR_STYLE,
      us_az_DEMOGRAPHICS.HAIR_LENGTH,
      us_az_DEMOGRAPHICS.FACIAL_HAIR,
      us_az_DEMOGRAPHICS.COUNTRY_OF_CITIZENSHIP,
      us_az_DEMOGRAPHICS.STATE,
      us_az_DEMOGRAPHICS.CHANGE_ID,
      us_az_DEMOGRAPHICS.JUVENILE_WAIVED,
      us_az_DEMOGRAPHICS.DOC_ID,
      us_az_DEMOGRAPHICS.PBMS_ID,
      us_az_DEMOGRAPHICS.MARITAL_STATUS_ID,
      us_az_DEMOGRAPHICS.GERIATRIC_WAIVED,
      us_az_DEMOGRAPHICS.PREA_STATUS_ID,
      us_az_DEMOGRAPHICS.ORIG_FACILITY_ID,
      us_az_DEMOGRAPHICS.TRACKING_NUMBER,
      us_az_DEMOGRAPHICS.CASE_NUMBER,
      us_az_DEMOGRAPHICS.FBI_NUMBER,
      us_az_DEMOGRAPHICS.BOOKING_NUMBER,
      us_az_DEMOGRAPHICS.DPP_ID,
      us_az_DEMOGRAPHICS.PRIMARY_LANGUAGE,
      us_az_DEMOGRAPHICS.INTERPRETER_REQUIRED,
      us_az_DEMOGRAPHICS.NO_DEPENDANT_CHILDREN,
      us_az_DEMOGRAPHICS.RELIGION,
      us_az_DEMOGRAPHICS.ETHNICITY,
      us_az_DEMOGRAPHICS.YRS_IN_DOC_STATE,
      us_az_DEMOGRAPHICS.MTHS_IN_DOC_STATE,
      us_az_DEMOGRAPHICS.SHOE_SIZE,
      us_az_DEMOGRAPHICS.PLACE_OF_BIRTH,
      us_az_DEMOGRAPHICS.STATE_OF_BIRTH_ID,
      us_az_DEMOGRAPHICS.COUNTRY_OF_BIRTH_ID,
      us_az_DEMOGRAPHICS.PHYSICAL_BUILD_ID,
      us_az_DEMOGRAPHICS.MOTHER_MAIDEN_FIRST_NAME,
      us_az_DEMOGRAPHICS.MOTHER_MAIDEN_SURNAME,
      us_az_DEMOGRAPHICS.CREATE_USERID,
      us_az_DEMOGRAPHICS.CREATE_DTM__raw,
      us_az_DEMOGRAPHICS.UPDT_USERID,
      us_az_DEMOGRAPHICS.UPDT_DTM__raw,
      us_az_DEMOGRAPHICS.ACTIVE_FLAG,
      us_az_DEMOGRAPHICS.file_id,
      us_az_DEMOGRAPHICS.is_deleted]
    sorts: [us_az_DEMOGRAPHICS.CREATE_DTM__raw]
    note_display: hover
    note_text: "Demographic information, indexed on person, for people found in the PERSON table."
    listen: 
      View Type: us_az_PERSON.view_type
      US_AZ_PERSON_ID: us_az_PERSON.PERSON_ID
    row: 6
    col: 0
    width: 24
    height: 6

  - name: OCCUPANCY
    title: OCCUPANCY
    explore: us_az_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_az_OCCUPANCY.primary_key,
      us_az_OCCUPANCY.OCCUPANCY_TYPE_ID,
      us_az_OCCUPANCY.LOCATION_ID,
      us_az_OCCUPANCY.OCCUPANCY_ID,
      us_az_OCCUPANCY.PERSON_ID,
      us_az_OCCUPANCY.DATE_FROM__raw,
      us_az_OCCUPANCY.DATE_TO__raw,
      us_az_OCCUPANCY.DETAILS,
      us_az_OCCUPANCY.CURRENT_OCCUPANCY,
      us_az_OCCUPANCY.CHANGE_ID,
      us_az_OCCUPANCY.NO_INFO_PROVIDED,
      us_az_OCCUPANCY.HOMELESS,
      us_az_OCCUPANCY.DOC_ID,
      us_az_OCCUPANCY.DPP_ID,
      us_az_OCCUPANCY.COMMENT_HOMELESS,
      us_az_OCCUPANCY.CREATE_USERID,
      us_az_OCCUPANCY.CREATE_DTM__raw,
      us_az_OCCUPANCY.UPDT_USERID,
      us_az_OCCUPANCY.UPDT_DTM__raw,
      us_az_OCCUPANCY.file_id,
      us_az_OCCUPANCY.is_deleted]
    sorts: [us_az_OCCUPANCY.DATE_FROM__raw]
    note_display: hover
    note_text: "Personal occupancy history; including permanent addresses, cities in which a person is/was homeless, and DOC facilities. All locations are listed as strings of numbers, which can be decoded by using LOCATION_ID as a foreign key with the LOCATION table."
    listen: 
      View Type: us_az_PERSON.view_type
      US_AZ_PERSON_ID: us_az_PERSON.PERSON_ID
    row: 12
    col: 0
    width: 24
    height: 6

  - name: DPP_EPISODE
    title: DPP_EPISODE
    explore: us_az_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_az_DPP_EPISODE.primary_key,
      us_az_DPP_EPISODE.DPP_ID,
      us_az_DPP_EPISODE.PERSON_ID,
      us_az_DPP_EPISODE.DPP_NUMBER,
      us_az_DPP_EPISODE.CASE_TYPE,
      us_az_DPP_EPISODE.INTERVIEW_DATE__raw,
      us_az_DPP_EPISODE.REVIEWER_ID,
      us_az_DPP_EPISODE.STATUS_ID,
      us_az_DPP_EPISODE.CHANGE_ID,
      us_az_DPP_EPISODE.TRACKING_NUMBER,
      us_az_DPP_EPISODE.INTERVIEW_STATUS_ID,
      us_az_DPP_EPISODE.DATE_COMPLETED__raw,
      us_az_DPP_EPISODE.DATE_RECEIVED__raw,
      us_az_DPP_EPISODE.ECC_ELIGIBILITY_STATUS,
      us_az_DPP_EPISODE.ECC_ABATEMENT_DATE__raw,
      us_az_DPP_EPISODE.ECC_ABATEMENT_DATE_DENIED,
      us_az_DPP_EPISODE.COURT_TITLE,
      us_az_DPP_EPISODE.COURT_FIRST_NAME,
      us_az_DPP_EPISODE.COURT_MIDDLE_NAME,
      us_az_DPP_EPISODE.COURT_LAST_NAME,
      us_az_DPP_EPISODE.COURT_SUFFIX,
      us_az_DPP_EPISODE.COURT_DATE_OF_BIRTH__raw,
      us_az_DPP_EPISODE.SUPERVISION_LEVEL_ID,
      us_az_DPP_EPISODE.SUPERVISION_LEVEL_STARTDATE__raw,
      us_az_DPP_EPISODE.SUPERVISION_LEVEL_ENDDATE__raw,
      us_az_DPP_EPISODE.RELEASE_TYPE_ID,
      us_az_DPP_EPISODE.CREATE_USERID,
      us_az_DPP_EPISODE.CREATE_DTM__raw,
      us_az_DPP_EPISODE.UPDT_DTM__raw,
      us_az_DPP_EPISODE.UPDT_USERID,
      us_az_DPP_EPISODE.ACTIVE_FLAG,
      us_az_DPP_EPISODE.LAST_CONTACT_DATE__raw,
      us_az_DPP_EPISODE.file_id,
      us_az_DPP_EPISODE.is_deleted]
    sorts: [us_az_DPP_EPISODE.INTERVIEW_DATE__raw]
    note_display: hover
    note_text: "This table contains information that was true at the time of intake for each stint a person spends on supervision. Some fields are updated once a person is released to liberty. This  table can be used to deduce the active supervision population, and serves as a base table for our supervision periods ingest view query and ADCRR's 960 report."
    listen: 
      View Type: us_az_PERSON.view_type
      US_AZ_PERSON_ID: us_az_PERSON.PERSON_ID
    row: 18
    col: 0
    width: 24
    height: 6

  - name: DOC_EPISODE
    title: DOC_EPISODE
    explore: us_az_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_az_DOC_EPISODE.primary_key,
      us_az_DOC_EPISODE.DOC_ID,
      us_az_DOC_EPISODE.PERSON_ID,
      us_az_DOC_EPISODE.DOC_NUMBER,
      us_az_DOC_EPISODE.BOOKING_NUMBER,
      us_az_DOC_EPISODE.CHANGE_ID,
      us_az_DOC_EPISODE.INTERVIEW_STATUS_ID,
      us_az_DOC_EPISODE.SENTENCE_STATUS_ID,
      us_az_DOC_EPISODE.REASON_CONFINEMENT_ID,
      us_az_DOC_EPISODE.DO_NOT_DISCLOSE,
      us_az_DOC_EPISODE.HEADQUARTERS,
      us_az_DOC_EPISODE.EN_ROUTE,
      us_az_DOC_EPISODE.DOC_FACILITY_ID,
      us_az_DOC_EPISODE.RESTRICTIVE_STATUS_ID,
      us_az_DOC_EPISODE.RESTRICTIVE_STATUS_DATE,
      us_az_DOC_EPISODE.PREV_RESTRIC_STATUS_ID,
      us_az_DOC_EPISODE.MPC_COUNTY_ID,
      us_az_DOC_EPISODE.JAIL_LOCATION_ID,
      us_az_DOC_EPISODE.PIA_LOCATION_ID,
      us_az_DOC_EPISODE.PIA_STATE_ID,
      us_az_DOC_EPISODE.ICC_TO_ID,
      us_az_DOC_EPISODE.SECURITY_LEVEL_ID,
      us_az_DOC_EPISODE.SECURITY_LEVEL_DATE__raw,
      us_az_DOC_EPISODE.CURRENT_STATUS_DATE__raw,
      us_az_DOC_EPISODE.IS_NO_TIME_CREDIT_RECORD,
      us_az_DOC_EPISODE.RETURN_TYPE_ID,
      us_az_DOC_EPISODE.DEMOGRAPHIC_COUNTY_ID,
      us_az_DOC_EPISODE.DEMOGRAPHIC_STATE_ID,
      us_az_DOC_EPISODE.OLD_REASON_CONFINEMENT_DESC,
      us_az_DOC_EPISODE.CR_END_DATE__raw,
      us_az_DOC_EPISODE.COURT_TITLE,
      us_az_DOC_EPISODE.COURT_FIRST_NAME,
      us_az_DOC_EPISODE.COURT_MIDDLE_NAME,
      us_az_DOC_EPISODE.COURT_LAST_NAME,
      us_az_DOC_EPISODE.COURT_SUFFIX,
      us_az_DOC_EPISODE.COURT_DATE_OF_BIRTH__raw,
      us_az_DOC_EPISODE.LAST_DATE_UPDATED__raw,
      us_az_DOC_EPISODE.ADMISSION_DATE__raw,
      us_az_DOC_EPISODE.INTAKE_COMPLETE_FLAG,
      us_az_DOC_EPISODE.ARS_NUMBER,
      us_az_DOC_EPISODE.CR_NUMBER,
      us_az_DOC_EPISODE.CREATE_USERID,
      us_az_DOC_EPISODE.CREATE_DTM__raw,
      us_az_DOC_EPISODE.UPDT_USERID,
      us_az_DOC_EPISODE.UPDT_DTM__raw,
      us_az_DOC_EPISODE.WORK_LEVEL_ID,
      us_az_DOC_EPISODE.DPP_ID,
      us_az_DOC_EPISODE.ADMISSION_TYPE,
      us_az_DOC_EPISODE.file_id,
      us_az_DOC_EPISODE.is_deleted]
    sorts: [us_az_DOC_EPISODE.SECURITY_LEVEL_DATE__raw]
    note_display: hover
    note_text: "This table contains information about periods of incarceration. Fields are updated in place over time as conditions of an incarceration stint change."
    listen: 
      View Type: us_az_PERSON.view_type
      US_AZ_PERSON_ID: us_az_PERSON.PERSON_ID
    row: 24
    col: 0
    width: 24
    height: 6

  - name: LOOKUPS
    title: LOOKUPS
    explore: us_az_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_az_LOOKUPS.primary_key,
      us_az_LOOKUPS.LOOKUP_ID,
      us_az_LOOKUPS.LOOKUP_CATEGORY,
      us_az_LOOKUPS.DESCRIPTION,
      us_az_LOOKUPS.CODE,
      us_az_LOOKUPS.OTHER,
      us_az_LOOKUPS.ACTIVE,
      us_az_LOOKUPS.PRIORITY,
      us_az_LOOKUPS.OTHER_2,
      us_az_LOOKUPS.OTHER_3,
      us_az_LOOKUPS.LOCALE_EN,
      us_az_LOOKUPS.LOCALE_DE,
      us_az_LOOKUPS.DESCRIPTION_DE,
      us_az_LOOKUPS.LOCALE_FR,
      us_az_LOOKUPS.DESCRIPTION_FR,
      us_az_LOOKUPS.LOCALE_NL,
      us_az_LOOKUPS.DESCRIPTION_NL,
      us_az_LOOKUPS.OTHER_4,
      us_az_LOOKUPS.PARENT_LOOKUP_ID,
      us_az_LOOKUPS.LOOK_CREATE_USERID,
      us_az_LOOKUPS.LOOK_CREATE_DTM__raw,
      us_az_LOOKUPS.LOOK_UPDT_USERID,
      us_az_LOOKUPS.LOOK_UPDT_DTM__raw,
      us_az_LOOKUPS.file_id,
      us_az_LOOKUPS.is_deleted]
    sorts: [us_az_LOOKUPS.LOOK_CREATE_DTM__raw]
    note_display: hover
    note_text: "A master lookup table for all values that may need to be looked up. Includes demographic descriptors, types of people involved in the system, types of facilities, types of detainers, classifications, and many more."
    listen: 
      View Type: us_az_PERSON.view_type
      US_AZ_PERSON_ID: us_az_PERSON.PERSON_ID
    row: 30
    col: 0
    width: 24
    height: 6

  - name: AZ_DOC_DNHW
    title: AZ_DOC_DNHW
    explore: us_az_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_az_AZ_DOC_DNHW.primary_key,
      us_az_AZ_DOC_DNHW.DNHW_ID,
      us_az_AZ_DOC_DNHW.ORIGINATING_PERSON_ID,
      us_az_AZ_DOC_DNHW.ORIGINATING_REASON_ID,
      us_az_AZ_DOC_DNHW.INVOLVED_PERSON_ID,
      us_az_AZ_DOC_DNHW.INVOLVED_REASON_ID,
      us_az_AZ_DOC_DNHW.DNHW_STATUS_ID,
      us_az_AZ_DOC_DNHW.COMMENTS,
      us_az_AZ_DOC_DNHW.CHANGE_ID,
      us_az_AZ_DOC_DNHW.ACTIVE,
      us_az_AZ_DOC_DNHW.CREATE_USERID,
      us_az_AZ_DOC_DNHW.CREATE_DTM__raw,
      us_az_AZ_DOC_DNHW.UPDT_USERID,
      us_az_AZ_DOC_DNHW.UPDT_DTM__raw,
      us_az_AZ_DOC_DNHW.ACTIVE_FLAG,
      us_az_AZ_DOC_DNHW.REMOVAL_COMMENTS,
      us_az_AZ_DOC_DNHW.file_id,
      us_az_AZ_DOC_DNHW.is_deleted]
    sorts: [us_az_AZ_DOC_DNHW.CREATE_DTM__raw]
    note_display: hover
    note_text: "Contains Do Not House With (DNHW) records, which identify pairs of people who should not be housed together. In ACIS, these appear under Population Management > Inmate DNHW List. A pair is usually recorded in one direction only, so check both person ID columns when looking for a person's DNHWs."
    listen: 
      View Type: us_az_PERSON.view_type
      US_AZ_PERSON_ID: us_az_PERSON.PERSON_ID
    row: 36
    col: 0
    width: 24
    height: 6

  - name: AZ_DOC_GANG_AFFILIATION
    title: AZ_DOC_GANG_AFFILIATION
    explore: us_az_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_az_AZ_DOC_GANG_AFFILIATION.primary_key,
      us_az_AZ_DOC_GANG_AFFILIATION.GANG_AFF_ID,
      us_az_AZ_DOC_GANG_AFFILIATION.PERSON_ID,
      us_az_AZ_DOC_GANG_AFFILIATION.GANG_ID,
      us_az_AZ_DOC_GANG_AFFILIATION.AFFILIATION_ID,
      us_az_AZ_DOC_GANG_AFFILIATION.AFFILIATION_TYPE_ID,
      us_az_AZ_DOC_GANG_AFFILIATION.STG_ID,
      us_az_AZ_DOC_GANG_AFFILIATION.STG_AFFILIATION_ID,
      us_az_AZ_DOC_GANG_AFFILIATION.STG_AFFILIATION_TYPE_ID,
      us_az_AZ_DOC_GANG_AFFILIATION.NICKNAME,
      us_az_AZ_DOC_GANG_AFFILIATION.EVER_MEMBER_GANG,
      us_az_AZ_DOC_GANG_AFFILIATION.MEMBER_STREET_OR_DOC,
      us_az_AZ_DOC_GANG_AFFILIATION.SERVED_SENTENCE_DOC,
      us_az_AZ_DOC_GANG_AFFILIATION.ACTIVE_MEMBER,
      us_az_AZ_DOC_GANG_AFFILIATION.TATTOOS,
      us_az_AZ_DOC_GANG_AFFILIATION.STG_DASHBOARD_FLAG,
      us_az_AZ_DOC_GANG_AFFILIATION.ADDITIONAL_INFO,
      us_az_AZ_DOC_GANG_AFFILIATION.CREATE_USERID,
      us_az_AZ_DOC_GANG_AFFILIATION.CREATE_DTM__raw,
      us_az_AZ_DOC_GANG_AFFILIATION.UPDT_USERID,
      us_az_AZ_DOC_GANG_AFFILIATION.UPDT_DTM__raw,
      us_az_AZ_DOC_GANG_AFFILIATION.ACTIVE_FLAG,
      us_az_AZ_DOC_GANG_AFFILIATION.CHANGE_ID,
      us_az_AZ_DOC_GANG_AFFILIATION.ENROLLEMENT_DECISION,
      us_az_AZ_DOC_GANG_AFFILIATION.APPROVEMENT_DATE__raw,
      us_az_AZ_DOC_GANG_AFFILIATION.APPROVED_BY,
      us_az_AZ_DOC_GANG_AFFILIATION.ENROLLEMENT_REQ_SUBMITTED,
      us_az_AZ_DOC_GANG_AFFILIATION.file_id,
      us_az_AZ_DOC_GANG_AFFILIATION.is_deleted]
    sorts: [us_az_AZ_DOC_GANG_AFFILIATION.CREATE_DTM__raw]
    note_display: hover
    note_text: "Contains one row per recorded gang or Security Threat Group (STG) affiliation for a person, including whether they are an active member and the status of any STG enrollment decision. This file is sent as a full historical export nightly."
    listen: 
      View Type: us_az_PERSON.view_type
      US_AZ_PERSON_ID: us_az_PERSON.PERSON_ID
    row: 42
    col: 0
    width: 24
    height: 6

  - name: MEA_PROFILES
    title: MEA_PROFILES
    explore: us_az_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_az_MEA_PROFILES.primary_key,
      us_az_MEA_PROFILES.USERID,
      us_az_MEA_PROFILES.FIRSTNAME,
      us_az_MEA_PROFILES.MIDDLENAME,
      us_az_MEA_PROFILES.SURNAME,
      us_az_MEA_PROFILES.EMAIL,
      us_az_MEA_PROFILES.DAYTEL,
      us_az_MEA_PROFILES.EVENINGTEL,
      us_az_MEA_PROFILES.MOBILE,
      us_az_MEA_PROFILES.CONTACTID,
      us_az_MEA_PROFILES.MESSAGES_ON,
      us_az_MEA_PROFILES.CULTURE,
      us_az_MEA_PROFILES.AQ_SEARCH_CRITERIA,
      us_az_MEA_PROFILES.JOB_CLASSIFICATION_ID,
      us_az_MEA_PROFILES.IS_ACTIVE,
      us_az_MEA_PROFILES.IS_CC_USER,
      us_az_MEA_PROFILES.APP_AREA_ID,
      us_az_MEA_PROFILES.LICENSE_TREATMENT_NUMBER,
      us_az_MEA_PROFILES.file_id,
      us_az_MEA_PROFILES.is_deleted]
    sorts: [us_az_MEA_PROFILES.USERID]
    note_display: hover
    note_text: "MEA Profiles of each person. This file has information on which officers are active and which have left the department."
    listen: 
      View Type: us_az_PERSON.view_type
      US_AZ_PERSON_ID: us_az_PERSON.PERSON_ID
    row: 48
    col: 0
    width: 24
    height: 6

  - name: RECIDIVIZ_REFERENCE_staff_id_override
    title: RECIDIVIZ_REFERENCE_staff_id_override
    explore: us_az_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_az_RECIDIVIZ_REFERENCE_staff_id_override.primary_key,
      us_az_RECIDIVIZ_REFERENCE_staff_id_override.RAW_FIRST_NAME,
      us_az_RECIDIVIZ_REFERENCE_staff_id_override.RAW_SURNAME,
      us_az_RECIDIVIZ_REFERENCE_staff_id_override.PERSON_ID,
      us_az_RECIDIVIZ_REFERENCE_staff_id_override.OVERRIDE_ID,
      us_az_RECIDIVIZ_REFERENCE_staff_id_override.USE_FIRST_NAME,
      us_az_RECIDIVIZ_REFERENCE_staff_id_override.USE_SURNAME,
      us_az_RECIDIVIZ_REFERENCE_staff_id_override.file_id,
      us_az_RECIDIVIZ_REFERENCE_staff_id_override.is_deleted]
    sorts: [us_az_RECIDIVIZ_REFERENCE_staff_id_override.PERSON_ID]
    note_display: hover
    note_text: "A reference file maintained by Recidiviz based on feedback from Arizona about users we are conflating as a result of grouping USERID values by full name. This sheet supports two use cases:  1. DISAMBIGUATION: When two employees share the same full name but are different people, each employee's PERSON_IDs are assigned a distinct OVERRIDE_ID so the state_staff view can group by (name, OVERRIDE_ID) to keep them separate.  For example, if we see these rows in the PERSON table: | RAW_FIRST_NAME | RAW_SURNAME | PERSON_ID | |-|-|-| |John|Doe|1| |John|Doe|2| |John|Doe|3|  We would assume that there is exactly one John Doe, and they have been assigned each of the PERSON_IDs 1, 2, and 3 at some point. If we then get feedback from AZ that there are actually two employees named John Doe, we would clarify which IDs belong to which John Doe, and input the following into this reference data:  | RAW_FIRST_NAME | RAW_SURNAME | PERSON_ID | OVERRIDE_ID | |-|-|-|-| |John|Doe|1|1| |John|Doe|2|2| |John|Doe|3|1|  This would allow us to differentiate between the two John Does: One who has had PERSON_IDs 1 and 3, and one who has had PERSON_ID 2.  2. NAME CANONICALIZATION: When the same employee has been registered more than once under slightly different name spellings (e.g., \"Brittany\" vs \"Britney\"), populate USE_FIRST_NAME and/or USE_SURNAME to replace the raw name before grouping. This causes all of that employee's accounts to group together into a single StateStaff entity. Leave OVERRIDE_ID empty for these rows so they merge into the same group as the canonical-name account.  | RAW_FIRST_NAME | RAW_SURNAME | PERSON_ID | OVERRIDE_ID | USE_FIRST_NAME | USE_SURNAME | |-|-|-|-|-|-| |Britney|Smith|222||Brittany||"
    listen: 
      View Type: us_az_PERSON.view_type
      US_AZ_PERSON_ID: us_az_PERSON.PERSON_ID
    row: 54
    col: 0
    width: 24
    height: 6

  - name: RECIDIVIZ_REFERENCE_supervisor_override
    title: RECIDIVIZ_REFERENCE_supervisor_override
    explore: us_az_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_az_RECIDIVIZ_REFERENCE_supervisor_override.primary_key,
      us_az_RECIDIVIZ_REFERENCE_supervisor_override.OFFICER_PERSON_ID,
      us_az_RECIDIVIZ_REFERENCE_supervisor_override.CORRECT_SUPERVISOR_PERSON_ID,
      us_az_RECIDIVIZ_REFERENCE_supervisor_override.OVERRIDE_DATE__raw,
      us_az_RECIDIVIZ_REFERENCE_supervisor_override.COMMENTS,
      us_az_RECIDIVIZ_REFERENCE_supervisor_override.file_id,
      us_az_RECIDIVIZ_REFERENCE_supervisor_override.is_deleted]
    sorts: [us_az_RECIDIVIZ_REFERENCE_supervisor_override.OVERRIDE_DATE__raw]
    note_display: hover
    note_text: "A reference file maintained by Recidiviz to manually correct supervisor assignments that cannot be accurately represented in ACIS. ACIS only allows supervisors to be assigned to officers from the same office, so cross-office supervisor relationships must be captured here.  For each row, the override takes precedence over the supervisor value from the state data for any state data row whose UPDT_DTM is on or before the OVERRIDE_DATE. Once the state sends us a more recent update (UPDT_DTM > OVERRIDE_DATE), the state's value is used instead — on the assumption that the state has corrected the relationship in ACIS.  For example, if an officer in Office A is actually supervised by a supervisor in Office B, ACIS may record no supervisor or the wrong supervisor for that officer. We would add a row like:  | OFFICER_PERSON_ID | CORRECT_SUPERVISOR_PERSON_ID | OVERRIDE_DATE | |-|-|-| | 12345 | 67890 | 2024-06-01 |  This would cause the supervisor for officer 12345 to be recorded as 67890 for any state data rows with UPDT_DTM on or before 2024-06-01. If AZ later corrects the relationship in ACIS, the new state-sourced supervisor will take precedence."
    listen: 
      View Type: us_az_PERSON.view_type
      US_AZ_PERSON_ID: us_az_PERSON.PERSON_ID
    row: 60
    col: 0
    width: 24
    height: 6

