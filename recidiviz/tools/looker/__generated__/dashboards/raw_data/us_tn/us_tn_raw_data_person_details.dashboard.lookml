# This file was automatically generated using a pulse-data script.
# To regenerate, see `recidiviz/tools/looker/raw_data/person_details_dashboard_generator.py`.

- dashboard: us_tn_raw_data_person_details
  title: Tennessee Raw Data Person Details
  description: For examining individuals in US_TN's raw data tables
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
    explore: us_tn_raw_data
    field: us_tn_OffenderName.view_type

  - name: US_TN_STAFF_USERID
    title: US_TN_STAFF_USERID
    type: field_filter
    default_value: ""
    allow_multiple_values: true
    required: false
    ui_config: 
      type: tag_list
      display: popover
    model: "@{model_name}"
    explore: us_tn_raw_data
    field: us_tn_MEA_PROFILES.USERID

  - name: US_TN_DOC
    title: US_TN_DOC
    type: field_filter
    default_value: ""
    allow_multiple_values: true
    required: false
    ui_config: 
      type: tag_list
      display: popover
    model: "@{model_name}"
    explore: us_tn_raw_data
    field: us_tn_OffenderName.OffenderID

  - name: US_TN_PERSON_ID
    title: US_TN_PERSON_ID
    type: field_filter
    default_value: ""
    allow_multiple_values: true
    required: false
    ui_config: 
      type: tag_list
      display: popover
    model: "@{model_name}"
    explore: us_tn_raw_data
    field: us_tn_PERSON.PERSON_ID

  elements:
  - name: OffenderName
    title: OffenderName
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_OffenderName.primary_key,
      us_tn_OffenderName.OffenderID,
      us_tn_OffenderName.SequenceNumber,
      us_tn_OffenderName.FirstName,
      us_tn_OffenderName.MiddleName,
      us_tn_OffenderName.LastName,
      us_tn_OffenderName.Suffix,
      us_tn_OffenderName.NameType,
      us_tn_OffenderName.OffenderStatus,
      us_tn_OffenderName.ActualSiteID,
      us_tn_OffenderName.Race,
      us_tn_OffenderName.Sex,
      us_tn_OffenderName.BirthDate__raw,
      us_tn_OffenderName.SocialSecurityNumber,
      us_tn_OffenderName.STGNicknameFlag,
      us_tn_OffenderName.LastUpdateUserID,
      us_tn_OffenderName.LastUpdateDate__raw,
      us_tn_OffenderName.file_id,
      us_tn_OffenderName.is_deleted]
    sorts: [us_tn_OffenderName.BirthDate__raw]
    note_display: hover
    note_text: "This entity stores a record for each alias (name) or nickname for people."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 0
    col: 0
    width: 24
    height: 6

  - name: Address
    title: Address
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_Address.primary_key,
      us_tn_Address.PersonID,
      us_tn_Address.AddressLine1,
      us_tn_Address.AddressLine2,
      us_tn_Address.AddressCity,
      us_tn_Address.AddressState,
      us_tn_Address.AddressZip,
      us_tn_Address.PhoneNumber,
      us_tn_Address.PhoneNumberType,
      us_tn_Address.AlternatePhoneNumber,
      us_tn_Address.LastUpdateUserID,
      us_tn_Address.LastUpdateDate__raw,
      us_tn_Address.file_id,
      us_tn_Address.is_deleted]
    sorts: [us_tn_Address.LastUpdateDate__raw]
    note_display: hover
    note_text: "This table contains the address information for any person in the TOMIS system."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 6
    col: 0
    width: 24
    height: 6

  - name: AssignedStaff
    title: AssignedStaff
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_AssignedStaff.primary_key,
      us_tn_AssignedStaff.StaffID,
      us_tn_AssignedStaff.OffenderID,
      us_tn_AssignedStaff.AssignmentType,
      us_tn_AssignedStaff.StartDate__raw,
      us_tn_AssignedStaff.EndDate__raw,
      us_tn_AssignedStaff.CaseType,
      us_tn_AssignedStaff.AssignmentBeginReason,
      us_tn_AssignedStaff.AssignmentEndReason,
      us_tn_AssignedStaff.AssignmentDueDate__raw,
      us_tn_AssignedStaff.SiteID,
      us_tn_AssignedStaff.LastUpdateUserID,
      us_tn_AssignedStaff.LastUpdateDate__raw,
      us_tn_AssignedStaff.file_id,
      us_tn_AssignedStaff.is_deleted]
    sorts: [us_tn_AssignedStaff.StartDate__raw]
    note_display: hover
    note_text: "This table contains at least one occurrence of each staff member assigned to a person, whether in custody, on parole or on probation."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 12
    col: 0
    width: 24
    height: 6

  - name: CAFScore
    title: CAFScore
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_CAFScore.primary_key,
      us_tn_CAFScore.OffenderID,
      us_tn_CAFScore.CAFDate,
      us_tn_CAFScore.CAFScore,
      us_tn_CAFScore.ScheduleAScore,
      us_tn_CAFScore.ScheduleBScore,
      us_tn_CAFScore.CAFCustodyLevel,
      us_tn_CAFScore.CategoryScore1,
      us_tn_CAFScore.CategoryScore2,
      us_tn_CAFScore.CategoryScore3,
      us_tn_CAFScore.CategoryScore4,
      us_tn_CAFScore.CategoryScore5,
      us_tn_CAFScore.CategoryScore6,
      us_tn_CAFScore.CategoryScore7,
      us_tn_CAFScore.CategoryScore8,
      us_tn_CAFScore.CategoryScore9,
      us_tn_CAFScore.CategoryScore10,
      us_tn_CAFScore.CategoryScore11,
      us_tn_CAFScore.CAFType,
      us_tn_CAFScore.CAFSiteID,
      us_tn_CAFScore.LastUpdateUserID,
      us_tn_CAFScore.LastUpdateDate,
      us_tn_CAFScore.file_id,
      us_tn_CAFScore.is_deleted]
    sorts: [us_tn_CAFScore.OffenderID, us_tn_CAFScore.CAFDate]
    note_display: hover
    note_text: "This table contains scores for CAF assessments."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 18
    col: 0
    width: 24
    height: 6

  - name: CellBedAssignment
    title: CellBedAssignment
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_CellBedAssignment.primary_key,
      us_tn_CellBedAssignment.OffenderID,
      us_tn_CellBedAssignment.AssignmentDateTime__raw,
      us_tn_CellBedAssignment.AssignedSiteID,
      us_tn_CellBedAssignment.AssignedUnitID,
      us_tn_CellBedAssignment.AssignedCellID,
      us_tn_CellBedAssignment.AssignedBedID,
      us_tn_CellBedAssignment.RequestedSiteID,
      us_tn_CellBedAssignment.RequestedUnitID,
      us_tn_CellBedAssignment.RequestedCellID,
      us_tn_CellBedAssignment.RequestedBedID,
      us_tn_CellBedAssignment.ActualSiteID,
      us_tn_CellBedAssignment.ActualUnitID,
      us_tn_CellBedAssignment.ActualCellID,
      us_tn_CellBedAssignment.ActualBedId,
      us_tn_CellBedAssignment.CustodyLevel,
      us_tn_CellBedAssignment.MoveReason1,
      us_tn_CellBedAssignment.MoveReason2,
      us_tn_CellBedAssignment.EndDate__raw,
      us_tn_CellBedAssignment.LastUpdateUserID,
      us_tn_CellBedAssignment.LastUpdateDate__raw,
      us_tn_CellBedAssignment.file_id,
      us_tn_CellBedAssignment.is_deleted]
    sorts: [us_tn_CellBedAssignment.AssignmentDateTime__raw]
    note_display: hover
    note_text: "This table contains information about individuals cell and bed assignemnts."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 24
    col: 0
    width: 24
    height: 6

  - name: Classification
    title: Classification
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_Classification.primary_key,
      us_tn_Classification.OffenderID,
      us_tn_Classification.CAFDate__raw,
      us_tn_Classification.ClassificationSequenceNumber,
      us_tn_Classification.ClassificationDueDate__raw,
      us_tn_Classification.HearingDateTime__raw,
      us_tn_Classification.WaiverSignedDate__raw,
      us_tn_Classification.NoticeWaiverReason,
      us_tn_Classification.PostedDate__raw,
      us_tn_Classification.ClassificationDate__raw,
      us_tn_Classification.ClassificationType,
      us_tn_Classification.StaffID,
      us_tn_Classification.RecommendedCustody,
      us_tn_Classification.TransferSiteID,
      us_tn_Classification.OverrideReason,
      us_tn_Classification.ClassificationDecisionDate__raw,
      us_tn_Classification.ClassificationDecision,
      us_tn_Classification.ApprovingAuthorityStaffID,
      us_tn_Classification.AppealRespondentStaffID,
      us_tn_Classification.ClassificationCommitteeStaffID1,
      us_tn_Classification.ClassificationCommitteeStaffID2,
      us_tn_Classification.ClassificationCommitteeStaffID3,
      us_tn_Classification.DenialReason,
      us_tn_Classification.AppealDecision,
      us_tn_Classification.AppealReceivedDate__raw,
      us_tn_Classification.AppealDecisionDate__raw,
      us_tn_Classification.AppealReasonComments,
      us_tn_Classification.AppealDecisionComments,
      us_tn_Classification.ProgramID1,
      us_tn_Classification.ProgramID2,
      us_tn_Classification.ProgramID3,
      us_tn_Classification.JobID1,
      us_tn_Classification.JobID2,
      us_tn_Classification.JobID3,
      us_tn_Classification.ClassID1,
      us_tn_Classification.ClassID2,
      us_tn_Classification.ClassID3,
      us_tn_Classification.ClassificationComments,
      us_tn_Classification.SegregationFlag,
      us_tn_Classification.LastUpdateUserID,
      us_tn_Classification.LastUpdateDate__raw,
      us_tn_Classification.file_id,
      us_tn_Classification.is_deleted]
    sorts: [us_tn_Classification.CAFDate__raw]
    note_display: hover
    note_text: "This entity stores information about the initial and all subsequent classifications of a person. This includes appeals and overrides and results of decisions related to the classification."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 30
    col: 0
    width: 24
    height: 6

  - name: ContactNoteType
    title: ContactNoteType
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_ContactNoteType.primary_key,
      us_tn_ContactNoteType.OffenderID,
      us_tn_ContactNoteType.ContactNoteDateTime,
      us_tn_ContactNoteType.ContactNoteType,
      us_tn_ContactNoteType.LastUpdateUserID,
      us_tn_ContactNoteType.LastUpdateDateTime,
      us_tn_ContactNoteType.file_id,
      us_tn_ContactNoteType.is_deleted]
    sorts: [us_tn_ContactNoteType.OffenderID, us_tn_ContactNoteType.ContactNoteDateTime, us_tn_ContactNoteType.ContactNoteType]
    note_display: hover
    note_text: "This table contains one occurrence for each contact between a staff and person."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 36
    col: 0
    width: 24
    height: 6

  - name: Disciplinary
    title: Disciplinary
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_Disciplinary.primary_key,
      us_tn_Disciplinary.OffenderID,
      us_tn_Disciplinary.IncidentID,
      us_tn_Disciplinary.IncidentDate__raw,
      us_tn_Disciplinary.DisciplinaryClass,
      us_tn_Disciplinary.ClassID,
      us_tn_Disciplinary.ClassSectionID,
      us_tn_Disciplinary.JobID,
      us_tn_Disciplinary.PositionID,
      us_tn_Disciplinary.OffenderAccount,
      us_tn_Disciplinary.WeaponsUsed,
      us_tn_Disciplinary.ViolenceLevel,
      us_tn_Disciplinary.RefuseToSignDate__raw,
      us_tn_Disciplinary.DispositionDate__raw,
      us_tn_Disciplinary.Disposition,
      us_tn_Disciplinary.AdvisorOffenderID,
      us_tn_Disciplinary.AdvisorStaffID,
      us_tn_Disciplinary.DecisionPersonID1,
      us_tn_Disciplinary.Decision1,
      us_tn_Disciplinary.DecisionPersonID2,
      us_tn_Disciplinary.Decision2,
      us_tn_Disciplinary.DecisionPersonID3,
      us_tn_Disciplinary.Decision3,
      us_tn_Disciplinary.DecisionPersonID4,
      us_tn_Disciplinary.Decision4,
      us_tn_Disciplinary.DecisionPersonID5,
      us_tn_Disciplinary.Decision5,
      us_tn_Disciplinary.PostedDateTime__raw,
      us_tn_Disciplinary.PostedByStaffID,
      us_tn_Disciplinary.LastUpdateUserID,
      us_tn_Disciplinary.LastUpdateDate__raw,
      us_tn_Disciplinary.file_id,
      us_tn_Disciplinary.is_deleted]
    sorts: [us_tn_Disciplinary.IncidentDate__raw]
    note_display: hover
    note_text: "This table contains all information relating to disciplinaries. Disciplinaries may result from an incident, or a job/class related action."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 42
    col: 0
    width: 24
    height: 6

  - name: DisciplinarySentence
    title: DisciplinarySentence
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_DisciplinarySentence.primary_key,
      us_tn_DisciplinarySentence.OffenderID,
      us_tn_DisciplinarySentence.IncidentID,
      us_tn_DisciplinarySentence.SentenceType,
      us_tn_DisciplinarySentence.RevisedPayRateAmount,
      us_tn_DisciplinarySentence.SentenceDate__raw,
      us_tn_DisciplinarySentence.TrustFundDeductionAmount,
      us_tn_DisciplinarySentence.SentenceHours,
      us_tn_DisciplinarySentence.SentenceDays,
      us_tn_DisciplinarySentence.SentenceWeeks,
      us_tn_DisciplinarySentence.SentenceMonths,
      us_tn_DisciplinarySentence.LastUpdateUserID,
      us_tn_DisciplinarySentence.LastUpdateDate__raw,
      us_tn_DisciplinarySentence.file_id,
      us_tn_DisciplinarySentence.is_deleted]
    sorts: [us_tn_DisciplinarySentence.SentenceDate__raw]
    note_display: hover
    note_text: "This table contains information about the sentences which result from a disciplinary."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 48
    col: 0
    width: 24
    height: 6

  - name: Diversion
    title: Diversion
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_Diversion.primary_key,
      us_tn_Diversion.OffenderID,
      us_tn_Diversion.ConvictionCounty,
      us_tn_Diversion.CaseYear,
      us_tn_Diversion.CaseNumber,
      us_tn_Diversion.CountNumber,
      us_tn_Diversion.DiversionType,
      us_tn_Diversion.DiversionStatus,
      us_tn_Diversion.StatusDate__raw,
      us_tn_Diversion.DiversionGrantedDate__raw,
      us_tn_Diversion.Offense,
      us_tn_Diversion.ExpirationDate__raw,
      us_tn_Diversion.JudicialCloseDate__raw,
      us_tn_Diversion.StaffID,
      us_tn_Diversion.LastModificationDate__raw,
      us_tn_Diversion.LastUpdateUserID,
      us_tn_Diversion.LastUpdateDate,
      us_tn_Diversion.file_id,
      us_tn_Diversion.is_deleted]
    sorts: [us_tn_Diversion.StatusDate__raw]
    note_display: hover
    note_text: "This table contains one occurrence for each diversion that applies to the specified case. These diversions apply to people who have not yet been sentenced."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 54
    col: 0
    width: 24
    height: 6

  - name: ISCRelatedSentence
    title: ISCRelatedSentence
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_ISCRelatedSentence.primary_key,
      us_tn_ISCRelatedSentence.OffenderID,
      us_tn_ISCRelatedSentence.Jurisdication,
      us_tn_ISCRelatedSentence.CaseYear,
      us_tn_ISCRelatedSentence.CaseNumber,
      us_tn_ISCRelatedSentence.CountNumber,
      us_tn_ISCRelatedSentence.RelatedJurisidicationCounty,
      us_tn_ISCRelatedSentence.RelatedCaseYear,
      us_tn_ISCRelatedSentence.RelatedCaseNumber,
      us_tn_ISCRelatedSentence.RelatedCountNumber,
      us_tn_ISCRelatedSentence.RelatedSentenceType,
      us_tn_ISCRelatedSentence.CrimeType,
      us_tn_ISCRelatedSentence.OriginalSentence,
      us_tn_ISCRelatedSentence.LastUpdateUserID,
      us_tn_ISCRelatedSentence.LastUpdateDate,
      us_tn_ISCRelatedSentence.file_id,
      us_tn_ISCRelatedSentence.is_deleted]
    sorts: [us_tn_ISCRelatedSentence.OffenderID, us_tn_ISCRelatedSentence.Jurisdication, us_tn_ISCRelatedSentence.CaseYear, us_tn_ISCRelatedSentence.CaseNumber, us_tn_ISCRelatedSentence.CountNumber, us_tn_ISCRelatedSentence.RelatedJurisidicationCounty, us_tn_ISCRelatedSentence.RelatedCaseYear, us_tn_ISCRelatedSentence.RelatedCaseNumber, us_tn_ISCRelatedSentence.RelatedCountNumber]
    note_display: hover
    note_text: "This table contains one occurrence for each sentence that is related to an ISC sentence. An ISC related sentence can be either consecutive to or concurrent with the \"parent\" ISC sentence."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 60
    col: 0
    width: 24
    height: 6

  - name: ISCSentence
    title: ISCSentence
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_ISCSentence.primary_key,
      us_tn_ISCSentence.OffenderID,
      us_tn_ISCSentence.Jurisdiction,
      us_tn_ISCSentence.CaseYear,
      us_tn_ISCSentence.CaseNumber,
      us_tn_ISCSentence.CountNumber,
      us_tn_ISCSentence.ForeignJurisdication,
      us_tn_ISCSentence.IndictmentNumber,
      us_tn_ISCSentence.ConvictedOffense,
      us_tn_ISCSentence.OffenseDate__raw,
      us_tn_ISCSentence.ISCSentencyType,
      us_tn_ISCSentence.WarrantNumber,
      us_tn_ISCSentence.Sentence,
      us_tn_ISCSentence.SentenceImposedDate__raw,
      us_tn_ISCSentence.DispositionCase,
      us_tn_ISCSentence.JudgeName,
      us_tn_ISCSentence.ReleaseEligibilityDate__raw,
      us_tn_ISCSentence.ExpirationDate__raw,
      us_tn_ISCSentence.ActualReleaseDAte__raw,
      us_tn_ISCSentence.ISCCreditDays,
      us_tn_ISCSentence.ISCCreditDeadTime,
      us_tn_ISCSentence.ISCPretrialCredit,
      us_tn_ISCSentence.LastUpdateUserID,
      us_tn_ISCSentence.LastUpdateDate,
      us_tn_ISCSentence.file_id,
      us_tn_ISCSentence.is_deleted]
    sorts: [us_tn_ISCSentence.OffenseDate__raw]
    note_display: hover
    note_text: "This table contains one occurrence for each out of Tennessee jurisdiction sentence tracked for the person."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 66
    col: 0
    width: 24
    height: 6

  - name: JOCharge
    title: JOCharge
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_JOCharge.primary_key,
      us_tn_JOCharge.OffenderID,
      us_tn_JOCharge.ConvictionCounty,
      us_tn_JOCharge.CaseYear,
      us_tn_JOCharge.CaseNumber,
      us_tn_JOCharge.CountNumber,
      us_tn_JOCharge.OffenderPlea,
      us_tn_JOCharge.Verdict,
      us_tn_JOCharge.ChargeOffense,
      us_tn_JOCharge.OffenseCounty,
      us_tn_JOCharge.AmendedChargeOffense,
      us_tn_JOCharge.ConvictionOffense,
      us_tn_JOCharge.ConvictionClass,
      us_tn_JOCharge.IndictmentClass,
      us_tn_JOCharge.CrimeType,
      us_tn_JOCharge.OffenseDate__raw,
      us_tn_JOCharge.PleaDate__raw,
      us_tn_JOCharge.SentenceImposedDate__raw,
      us_tn_JOCharge.SentenceLaw,
      us_tn_JOCharge.SentenceOffenderType,
      us_tn_JOCharge.SentencedTo,
      us_tn_JOCharge.WorkRelease,
      us_tn_JOCharge.SuspendedToProbation,
      us_tn_JOCharge.SplitConfinementBalanceType,
      us_tn_JOCharge.MultipleRapistFlag,
      us_tn_JOCharge.ChildRapistFlag,
      us_tn_JOCharge.RepeatViolentOffenderFlag,
      us_tn_JOCharge.SchoolZoneFlag,
      us_tn_JOCharge.MethRelatedFlag,
      us_tn_JOCharge.FirearmFlag,
      us_tn_JOCharge.GangRelatedFlag,
      us_tn_JOCharge.ChildPredatorFlag,
      us_tn_JOCharge.AlternatePercentRange,
      us_tn_JOCharge.AggrevatedRapeFlag,
      us_tn_JOCharge.ChildSexAbuseFlag,
      us_tn_JOCharge.MultipleFirearmFlag,
      us_tn_JOCharge.LastUpdateUserID,
      us_tn_JOCharge.LastUpdateDate,
      us_tn_JOCharge.file_id,
      us_tn_JOCharge.is_deleted]
    sorts: [us_tn_JOCharge.OffenseDate__raw]
    note_display: hover
    note_text: "This table contains one occurrence for each judgment order received by a person. This table contains information about the charge contained on the judgment order."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 72
    col: 0
    width: 24
    height: 6

  - name: JOIdentification
    title: JOIdentification
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_JOIdentification.primary_key,
      us_tn_JOIdentification.OffenderID,
      us_tn_JOIdentification.ConvictionCounty,
      us_tn_JOIdentification.CaseYear,
      us_tn_JOIdentification.CaseNumber,
      us_tn_JOIdentification.CountNumber,
      us_tn_JOIdentification.FirstName,
      us_tn_JOIdentification.MiddleName,
      us_tn_JOIdentification.LastName,
      us_tn_JOIdentification.SuffixName,
      us_tn_JOIdentification.BirthDate__raw,
      us_tn_JOIdentification.SocialSecurityNumber,
      us_tn_JOIdentification.IndictmentNumber,
      us_tn_JOIdentification.WarrantNumber,
      us_tn_JOIdentification.JudicialDistrict,
      us_tn_JOIdentification.JudicialDivision,
      us_tn_JOIdentification.DefenseAttorneyName,
      us_tn_JOIdentification.DistrictAttorneyName,
      us_tn_JOIdentification.DefenseAttorneyType,
      us_tn_JOIdentification.SIDNumber,
      us_tn_JOIdentification.CountyOffenderID,
      us_tn_JOIdentification.PostedDate__raw,
      us_tn_JOIdentification.VictimRelation,
      us_tn_JOIdentification.VictimAge,
      us_tn_JOIdentification.ArrestedDate__raw,
      us_tn_JOIdentification.LastUpdateUserID,
      us_tn_JOIdentification.LastUpdateDate,
      us_tn_JOIdentification.file_id,
      us_tn_JOIdentification.is_deleted]
    sorts: [us_tn_JOIdentification.BirthDate__raw]
    note_display: hover
    note_text: "This table contains one occurrence for each judgment order received by a person, and contains information to identify that judgment order."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 78
    col: 0
    width: 24
    height: 6

  - name: JOMiscellaneous
    title: JOMiscellaneous
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_JOMiscellaneous.primary_key,
      us_tn_JOMiscellaneous.OffenderID,
      us_tn_JOMiscellaneous.ConvictionCounty,
      us_tn_JOMiscellaneous.CaseYear,
      us_tn_JOMiscellaneous.CaseNumber,
      us_tn_JOMiscellaneous.CountNumber,
      us_tn_JOMiscellaneous.JudgeName,
      us_tn_JOMiscellaneous.JOStatusDate__raw,
      us_tn_JOMiscellaneous.JOStatus,
      us_tn_JOMiscellaneous.OverridenToLegalFlag,
      us_tn_JOMiscellaneous.JOEntryDate__raw,
      us_tn_JOMiscellaneous.LastLetterCreatedDate__raw,
      us_tn_JOMiscellaneous.PostConvictionReliefConvictionCounty,
      us_tn_JOMiscellaneous.PostConvictionReliefCaseYear,
      us_tn_JOMiscellaneous.PostConvictionReliefCaseNumber,
      us_tn_JOMiscellaneous.PostConvictionReliefCountNumber,
      us_tn_JOMiscellaneous.LastAppealFinalizedDate__raw,
      us_tn_JOMiscellaneous.LastAmendmentFiledDate__raw,
      us_tn_JOMiscellaneous.LastPostConvictionReliefDate__raw,
      us_tn_JOMiscellaneous.LastAppealDecision,
      us_tn_JOMiscellaneous.LastJudgmentOrderChangeDate__raw,
      us_tn_JOMiscellaneous.LastUpdateUserID,
      us_tn_JOMiscellaneous.LastUpdateDate,
      us_tn_JOMiscellaneous.file_id,
      us_tn_JOMiscellaneous.is_deleted]
    sorts: [us_tn_JOMiscellaneous.JOStatusDate__raw]
    note_display: hover
    note_text: "This table contains one occurrence for each judgment order received by an offender. This table contains miscellaneous information about the judgment order."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 84
    col: 0
    width: 24
    height: 6

  - name: JOSentence
    title: JOSentence
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_JOSentence.primary_key,
      us_tn_JOSentence.OffenderID,
      us_tn_JOSentence.ConvictionCounty,
      us_tn_JOSentence.CaseYear,
      us_tn_JOSentence.CaseNumber,
      us_tn_JOSentence.CountNumber,
      us_tn_JOSentence.ExecutionDate__raw,
      us_tn_JOSentence.FirstConfinementCompletedDate__raw,
      us_tn_JOSentence.CalculatedPretrialCredits,
      us_tn_JOSentence.CalculatedSheriffCredits,
      us_tn_JOSentence.PretrialJailCredits,
      us_tn_JOSentence.CalculatedPretrialJailBehaviorCredits,
      us_tn_JOSentence.CriminalInjuryCompensationAmount,
      us_tn_JOSentence.SupervisionFeeAmount,
      us_tn_JOSentence.ChildSupportAmount,
      us_tn_JOSentence.CourtCostAmount,
      us_tn_JOSentence.CourtFineAmount,
      us_tn_JOSentence.RenderedInfamousFlag,
      us_tn_JOSentence.EnhancementYears,
      us_tn_JOSentence.MaximumSentenceYears,
      us_tn_JOSentence.MaximumSentenceMonths,
      us_tn_JOSentence.MaximumSentenceDays,
      us_tn_JOSentence.MaximumSentenceWeekends,
      us_tn_JOSentence.MinimumSentenceYears,
      us_tn_JOSentence.MinimumSentenceMonths,
      us_tn_JOSentence.MinimumSentenceDays,
      us_tn_JOSentence.WorkReleaseYears,
      us_tn_JOSentence.WorkReleaseMonths,
      us_tn_JOSentence.WorkReleaseDays,
      us_tn_JOSentence.ProbationSentenceYears,
      us_tn_JOSentence.ProbationSentenceMonths,
      us_tn_JOSentence.ProbationSentenceDays,
      us_tn_JOSentence.FirstSplitConfinementYears,
      us_tn_JOSentence.FirstSplitConfinementMonths,
      us_tn_JOSentence.FirstSplitConfinementDays,
      us_tn_JOSentence.SecondSplitConfinementYears,
      us_tn_JOSentence.SecondSplitConfinementMonths,
      us_tn_JOSentence.SecondSplitConfinementDays,
      us_tn_JOSentence.Period,
      us_tn_JOSentence.LifeDeathHabitual,
      us_tn_JOSentence.UnpaidCommunityServiceHours,
      us_tn_JOSentence.UnpaidCommunityServiceDays,
      us_tn_JOSentence.UnpaidCommunityServiceWeeks,
      us_tn_JOSentence.UnpaidCommunityServiceMonths,
      us_tn_JOSentence.LifetimeSupervision,
      us_tn_JOSentence.DrugCourtFlag,
      us_tn_JOSentence.UnsupervisedPrivateProbationFlag,
      us_tn_JOSentence.HIVSpecimenFlag,
      us_tn_JOSentence.SexOffenderTaxAmount,
      us_tn_JOSentence.MandatoryMinimumStartDate__raw,
      us_tn_JOSentence.AbuseRegisterFlag,
      us_tn_JOSentence.StayExecutionDate__raw,
      us_tn_JOSentence.CommunityCorrectionYears,
      us_tn_JOSentence.CommunityCorrectionMonths,
      us_tn_JOSentence.CommunityCorrectionDays,
      us_tn_JOSentence.LastUpdateUserID,
      us_tn_JOSentence.LastUpdateDate,
      us_tn_JOSentence.file_id,
      us_tn_JOSentence.is_deleted]
    sorts: [us_tn_JOSentence.ExecutionDate__raw]
    note_display: hover
    note_text: "Each row in this table is for a single sentence of a single  judgment order received by a person. It can be linked to other 'JO' tables."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 90
    col: 0
    width: 24
    height: 6

  - name: JOSpecialConditions
    title: JOSpecialConditions
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_JOSpecialConditions.primary_key,
      us_tn_JOSpecialConditions.OffenderID,
      us_tn_JOSpecialConditions.ConvictionCounty,
      us_tn_JOSpecialConditions.CaseYear,
      us_tn_JOSpecialConditions.CaseNumber,
      us_tn_JOSpecialConditions.CountNumber,
      us_tn_JOSpecialConditions.PageNumber,
      us_tn_JOSpecialConditions.LineNumber,
      us_tn_JOSpecialConditions.SpecialConditions,
      us_tn_JOSpecialConditions.LastUpdateUserID,
      us_tn_JOSpecialConditions.LastUpdateDate,
      us_tn_JOSpecialConditions.file_id,
      us_tn_JOSpecialConditions.is_deleted]
    sorts: [us_tn_JOSpecialConditions.OffenderID, us_tn_JOSpecialConditions.ConvictionCounty, us_tn_JOSpecialConditions.CaseYear, us_tn_JOSpecialConditions.CaseNumber, us_tn_JOSpecialConditions.CountNumber, us_tn_JOSpecialConditions.PageNumber, us_tn_JOSpecialConditions.LineNumber]
    note_display: hover
    note_text: "This table contains multiple occurences for each Judgement Order Special Condition."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 96
    col: 0
    width: 24
    height: 6

  - name: Offender
    title: Offender
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_Offender.primary_key,
      us_tn_Offender.OffenderID,
      us_tn_Offender.AssignedSiteID,
      us_tn_Offender.AssignedUnitID,
      us_tn_Offender.AssignedCellID,
      us_tn_Offender.AssignedBedID,
      us_tn_Offender.ActualUnitID,
      us_tn_Offender.ActualCellID,
      us_tn_Offender.ActualBedID,
      us_tn_Offender.CustodyLevel,
      us_tn_Offender.NumberOffenderVisitor,
      us_tn_Offender.EscapeFlag,
      us_tn_Offender.EscapeHistoryFlag,
      us_tn_Offender.Jurisdication,
      us_tn_Offender.ArchiveDate__raw,
      us_tn_Offender.AbscondedParoleFlag,
      us_tn_Offender.AbscondedProbationFlag,
      us_tn_Offender.AbscondedCommunityCorrectionFlag,
      us_tn_Offender.ParoleOfficeID,
      us_tn_Offender.ProbationOfficeID,
      us_tn_Offender.CommunityCorrectionOfficeID,
      us_tn_Offender.NotInCustodyDate__raw,
      us_tn_Offender.NotIncustoryReason,
      us_tn_Offender.VisitorRelationshipResetDate,
      us_tn_Offender.PostedByStaffID,
      us_tn_Offender.PostedDate__raw,
      us_tn_Offender.LastUpdateUserID,
      us_tn_Offender.LastUpdateDate__raw,
      us_tn_Offender.file_id,
      us_tn_Offender.is_deleted]
    sorts: [us_tn_Offender.ArchiveDate__raw]
    note_display: hover
    note_text: "This table contains one occurrence for each person in the TOMIS system. It contains location information used throughout the system. It is the \"parent\" table for associated person tables."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 102
    col: 0
    width: 24
    height: 6

  - name: OffenderAttributes
    title: OffenderAttributes
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_OffenderAttributes.primary_key,
      us_tn_OffenderAttributes.OffenderID,
      us_tn_OffenderAttributes.Weight,
      us_tn_OffenderAttributes.HeightFeet,
      us_tn_OffenderAttributes.HeightInches,
      us_tn_OffenderAttributes.EyeColor,
      us_tn_OffenderAttributes.HairColor,
      us_tn_OffenderAttributes.Complexion,
      us_tn_OffenderAttributes.MaritalStatus,
      us_tn_OffenderAttributes.DriverLicenseState,
      us_tn_OffenderAttributes.DriverLicenseNumber,
      us_tn_OffenderAttributes.ScarsMarksTattoos,
      us_tn_OffenderAttributes.Religion,
      us_tn_OffenderAttributes.BirthCounty,
      us_tn_OffenderAttributes.BirthState,
      us_tn_OffenderAttributes.NCICFingerprintID,
      us_tn_OffenderAttributes.TennesseeFingerprintID,
      us_tn_OffenderAttributes.DeathType,
      us_tn_OffenderAttributes.DeathDate__raw,
      us_tn_OffenderAttributes.DeathLocation,
      us_tn_OffenderAttributes.DisposalType,
      us_tn_OffenderAttributes.DisposalDate__raw,
      us_tn_OffenderAttributes.DisposalLocation,
      us_tn_OffenderAttributes.DeathPostedByStaffID,
      us_tn_OffenderAttributes.OBSCISID,
      us_tn_OffenderAttributes.RestoreDate__raw,
      us_tn_OffenderAttributes.DeathSiteID,
      us_tn_OffenderAttributes.DeathCertificateFlag,
      us_tn_OffenderAttributes.OldFBINumber,
      us_tn_OffenderAttributes.OldSTGAffiliation,
      us_tn_OffenderAttributes.OldSTG,
      us_tn_OffenderAttributes.OldSTGComments,
      us_tn_OffenderAttributes.CitizenshipCountry,
      us_tn_OffenderAttributes.BirthPlace,
      us_tn_OffenderAttributes.AlienID,
      us_tn_OffenderAttributes.FBINumber,
      us_tn_OffenderAttributes.SIDNumber,
      us_tn_OffenderAttributes.LastUpdateUserID,
      us_tn_OffenderAttributes.LastUpdateDate__raw,
      us_tn_OffenderAttributes.file_id,
      us_tn_OffenderAttributes.is_deleted]
    sorts: [us_tn_OffenderAttributes.DeathDate__raw]
    note_display: hover
    note_text: "This table contains miscellaneous information about a person, such as height, weight, hair color, etc."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 108
    col: 0
    width: 24
    height: 6

  - name: OffenderMovement
    title: OffenderMovement
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_OffenderMovement.primary_key,
      us_tn_OffenderMovement.OffenderID,
      us_tn_OffenderMovement.MovementDateTime,
      us_tn_OffenderMovement.MovementType,
      us_tn_OffenderMovement.MovementReason,
      us_tn_OffenderMovement.FromLocationID,
      us_tn_OffenderMovement.ToLocationID,
      us_tn_OffenderMovement.ArrivalDepartureFlag,
      us_tn_OffenderMovement.LastUpdateUserID,
      us_tn_OffenderMovement.LastUpdateDate,
      us_tn_OffenderMovement.file_id,
      us_tn_OffenderMovement.is_deleted]
    sorts: [us_tn_OffenderMovement.OffenderID, us_tn_OffenderMovement.MovementDateTime]
    note_display: hover
    note_text: "This table contains one occurrence for every arrivel and/or departure of a person  from an institution."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 114
    col: 0
    width: 24
    height: 6

  - name: PERSON
    title: PERSON
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_PERSON.primary_key,
      us_tn_PERSON.PERSON_ID,
      us_tn_PERSON.PERSON_TYPE_ID,
      us_tn_PERSON.FIRST_NAME,
      us_tn_PERSON.MIDDLE_NAME,
      us_tn_PERSON.SURNAME,
      us_tn_PERSON.DATE_OF_BIRTH__raw,
      us_tn_PERSON.GENDER,
      us_tn_PERSON.TITLE,
      us_tn_PERSON.SUFFIX,
      us_tn_PERSON.CHANGE_ID,
      us_tn_PERSON.NO_NAME_PROVIDED,
      us_tn_PERSON.RESTRICTED_OWNER,
      us_tn_PERSON.DOB_UNKNOWN,
      us_tn_PERSON.PERSON_TYPE_OTHER,
      us_tn_PERSON.DOC_FACILITY_ID,
      us_tn_PERSON.HOUSING_STATUS_ID,
      us_tn_PERSON.DATE_STATUS_CHANGED__raw,
      us_tn_PERSON.OFFICE_LOCATION_ID,
      us_tn_PERSON.MAIDEN_NAME,
      us_tn_PERSON.IS_MERGED,
      us_tn_PERSON.STATUS_ID,
      us_tn_PERSON.ADC_NUMBER,
      us_tn_PERSON.CREATE_USERID,
      us_tn_PERSON.CREATE_DTM__raw,
      us_tn_PERSON.UPDT_USERID,
      us_tn_PERSON.UPDT_DTM__raw,
      us_tn_PERSON.DOC_UNIT_ID,
      us_tn_PERSON.DONOT_REHIRE_FLAG,
      us_tn_PERSON.STATUS_DATE__raw,
      us_tn_PERSON.file_id,
      us_tn_PERSON.is_deleted]
    sorts: [us_tn_PERSON.DATE_OF_BIRTH__raw]
    note_display: hover
    note_text: "Person master table in MiCase, holding primary name, date of birth, gender, and current housing/office location for both JII and staff records. Keyed on PERSON_ID. 5 of 29 columns have no comment in the MiCase data dictionary and are left undocumented here."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 120
    col: 0
    width: 24
    height: 6

  - name: Sentence
    title: Sentence
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_Sentence.primary_key,
      us_tn_Sentence.OffenderID,
      us_tn_Sentence.ConvictionCounty,
      us_tn_Sentence.CaseYear,
      us_tn_Sentence.CaseNumber,
      us_tn_Sentence.CountNumber,
      us_tn_Sentence.SentenceChangedDate__raw,
      us_tn_Sentence.SentenceStatus,
      us_tn_Sentence.SentenceStatusDate__raw,
      us_tn_Sentence.SentenceEffectiveDate__raw,
      us_tn_Sentence.FullExpirationDate__raw,
      us_tn_Sentence.ExpirationDate__raw,
      us_tn_Sentence.SafetyValveDate__raw,
      us_tn_Sentence.ReleaseEligibilityDate__raw,
      us_tn_Sentence.EarliestPossibleReleaseDate__raw,
      us_tn_Sentence.MandatoryParoleDate__raw,
      us_tn_Sentence.RegularParoleDate__raw,
      us_tn_Sentence.ProbationaryParoleDate__raw,
      us_tn_Sentence.TotalPPSCCredits,
      us_tn_Sentence.TotalBehaviorCredits,
      us_tn_Sentence.TotalProgramCredits,
      us_tn_Sentence.TotalGEDCredits,
      us_tn_Sentence.TotalLiteraryCredits,
      us_tn_Sentence.TotalDrugAlcoholCredits,
      us_tn_Sentence.TotalEducationAttendanceCredits,
      us_tn_Sentence.TotalLostGoodConductCredits,
      us_tn_Sentence.TotalDeadTime,
      us_tn_Sentence.TotalDelinquentTime,
      us_tn_Sentence.TotalStreetTime,
      us_tn_Sentence.RangePercent,
      us_tn_Sentence.InactivePardonedFlag,
      us_tn_Sentence.InactiveDismissedFlag,
      us_tn_Sentence.InactiveCommutedFlag,
      us_tn_Sentence.InactiveExpiredFlag,
      us_tn_Sentence.InactiveAwaitingRetrialFlag,
      us_tn_Sentence.InactiveCourtOrderFlag,
      us_tn_Sentence.ConfinementExpirationDate__raw,
      us_tn_Sentence.ConvertedPPSCCredits,
      us_tn_Sentence.ConvertedBehaviorCredits,
      us_tn_Sentence.ConvertedProgramCredits,
      us_tn_Sentence.ConvertedDeadTime,
      us_tn_Sentence.ConvertedLostGoodConductCredits,
      us_tn_Sentence.ConfinementFullExpirationDate__raw,
      us_tn_Sentence.SlagleFlag,
      us_tn_Sentence.ViolentOneHundredPercentFlag,
      us_tn_Sentence.NoPreviousParoleFlag,
      us_tn_Sentence.OriginalBehaviorCredits,
      us_tn_Sentence.OriginalProgramCredits,
      us_tn_Sentence.OriginalPPSCCredits,
      us_tn_Sentence.RemovedBehaviorCredits,
      us_tn_Sentence.RemovedProgramCredits,
      us_tn_Sentence.RemovedPPSCCredits,
      us_tn_Sentence.ReinstatedBehaviorCredits,
      us_tn_Sentence.ReinstatedProgramCredits,
      us_tn_Sentence.ReinstatedPPSCCredits,
      us_tn_Sentence.ConsecutiveConvictionCounty,
      us_tn_Sentence.ConsecutiveCaseYear,
      us_tn_Sentence.ConsecutiveCaseNumber,
      us_tn_Sentence.ConsecutiveCountNumber,
      us_tn_Sentence.AuthorizedLostGoodConductFlag,
      us_tn_Sentence.SafetyValveOverrideFlag,
      us_tn_Sentence.TotalTreatmentCredits,
      us_tn_Sentence.TotalJailEd,
      us_tn_Sentence.LastUpdateUserID,
      us_tn_Sentence.LastUpdateDate,
      us_tn_Sentence.file_id,
      us_tn_Sentence.is_deleted]
    sorts: [us_tn_Sentence.SentenceChangedDate__raw]
    note_display: hover
    note_text: "This entity stores information about each sentence which applies to a certain offense.  This includes suspendedsentences, probation, SAIU, etc. Fields starting with 'Consecutive' denote sentence information that this sentence is *consecutive to*, meaning the sentence information in the 'Consecutive' fields is this row's parent sentence and will have been served before this row's sentence."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 126
    col: 0
    width: 24
    height: 6

  - name: SentenceAction
    title: SentenceAction
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_SentenceAction.primary_key,
      us_tn_SentenceAction.OffenderID,
      us_tn_SentenceAction.ConvictionCounty,
      us_tn_SentenceAction.CaseYear,
      us_tn_SentenceAction.CaseNumber,
      us_tn_SentenceAction.CountNumber,
      us_tn_SentenceAction.ActionDate__raw,
      us_tn_SentenceAction.SequenceNumber,
      us_tn_SentenceAction.SentenceAction,
      us_tn_SentenceAction.StaffID,
      us_tn_SentenceAction.LastUpdateUserID,
      us_tn_SentenceAction.LastUpdateDate,
      us_tn_SentenceAction.file_id,
      us_tn_SentenceAction.is_deleted]
    sorts: [us_tn_SentenceAction.ActionDate__raw]
    note_display: hover
    note_text: "This table contains one occurrence for sentence action that is posted for the specified sentence."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 132
    col: 0
    width: 24
    height: 6

  - name: SentenceMiscellaneous
    title: SentenceMiscellaneous
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_SentenceMiscellaneous.primary_key,
      us_tn_SentenceMiscellaneous.OffenderID,
      us_tn_SentenceMiscellaneous.ConvictionCounty,
      us_tn_SentenceMiscellaneous.CaseYear,
      us_tn_SentenceMiscellaneous.CaseNumber,
      us_tn_SentenceMiscellaneous.CountNumber,
      us_tn_SentenceMiscellaneous.BOPDate__raw,
      us_tn_SentenceMiscellaneous.CustodialParoleDate__raw,
      us_tn_SentenceMiscellaneous.AlternateSentenceImposeDate__raw,
      us_tn_SentenceMiscellaneous.CustodialParoleDateFlag,
      us_tn_SentenceMiscellaneous.BOPFlag,
      us_tn_SentenceMiscellaneous.StaffID,
      us_tn_SentenceMiscellaneous.DeclineToExpireFlag,
      us_tn_SentenceMiscellaneous.CustodialParoleDateCode,
      us_tn_SentenceMiscellaneous.ConvictOffenderParole,
      us_tn_SentenceMiscellaneous.LastModificationDate__raw,
      us_tn_SentenceMiscellaneous.LastUpatedUserID,
      us_tn_SentenceMiscellaneous.LastUpdateDate,
      us_tn_SentenceMiscellaneous.file_id,
      us_tn_SentenceMiscellaneous.is_deleted]
    sorts: [us_tn_SentenceMiscellaneous.BOPDate__raw]
    note_display: hover
    note_text: "This table contains one occurrence for each sentence received by the person. It contains miscellaneous information about the sentence."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 138
    col: 0
    width: 24
    height: 6

  - name: SupervisionPlan
    title: SupervisionPlan
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_SupervisionPlan.primary_key,
      us_tn_SupervisionPlan.OffenderID,
      us_tn_SupervisionPlan.PlanStartDate__raw,
      us_tn_SupervisionPlan.PlanType,
      us_tn_SupervisionPlan.PlanEndDate__raw,
      us_tn_SupervisionPlan.StandardStartDate__raw,
      us_tn_SupervisionPlan.StandardEndDate__raw,
      us_tn_SupervisionPlan.SupervisionLevel,
      us_tn_SupervisionPlan.OPIScore,
      us_tn_SupervisionPlan.GroupReportFlag,
      us_tn_SupervisionPlan.ProgramID1,
      us_tn_SupervisionPlan.ProgramFrequency1,
      us_tn_SupervisionPlan.ProgramPeriod1,
      us_tn_SupervisionPlan.ProgramID2,
      us_tn_SupervisionPlan.ProgramFrequency2,
      us_tn_SupervisionPlan.ProgramPeriod2,
      us_tn_SupervisionPlan.ProgramID3,
      us_tn_SupervisionPlan.ProgramFrequency3,
      us_tn_SupervisionPlan.ProgramPeriod3,
      us_tn_SupervisionPlan.ProgramID4,
      us_tn_SupervisionPlan.ProgramFrequency4,
      us_tn_SupervisionPlan.ProgramPeriod4,
      us_tn_SupervisionPlan.ProgramID5,
      us_tn_SupervisionPlan.ProgramFrequency5,
      us_tn_SupervisionPlan.ProgramPeriod5,
      us_tn_SupervisionPlan.Condition1,
      us_tn_SupervisionPlan.ConditionFrequency1,
      us_tn_SupervisionPlan.ConditionPeriod1,
      us_tn_SupervisionPlan.Condition2,
      us_tn_SupervisionPlan.ConditionFrequency2,
      us_tn_SupervisionPlan.ConditionPeriod2,
      us_tn_SupervisionPlan.Condition3,
      us_tn_SupervisionPlan.ConditionFrequency3,
      us_tn_SupervisionPlan.ConditionPeriod3,
      us_tn_SupervisionPlan.Condition4,
      us_tn_SupervisionPlan.ConditionFrequency4,
      us_tn_SupervisionPlan.ConditionPeriod4,
      us_tn_SupervisionPlan.Condition5,
      us_tn_SupervisionPlan.ConditionFrequency5,
      us_tn_SupervisionPlan.ConditionPeriod5,
      us_tn_SupervisionPlan.SiteID,
      us_tn_SupervisionPlan.StaffID,
      us_tn_SupervisionPlan.PostedByStaffID,
      us_tn_SupervisionPlan.PostedDate__raw,
      us_tn_SupervisionPlan.LastUpdateStaffID,
      us_tn_SupervisionPlan.LastUpdateUserID,
      us_tn_SupervisionPlan.LastUpdateDate,
      us_tn_SupervisionPlan.SexOffenderSupervisionFlag,
      us_tn_SupervisionPlan.SexOffenderSupervisionType,
      us_tn_SupervisionPlan.GPSSupervisionFlag,
      us_tn_SupervisionPlan.RFSupervisionFlag,
      us_tn_SupervisionPlan.IOTSupervisionFlag,
      us_tn_SupervisionPlan.WarrantOnBond,
      us_tn_SupervisionPlan.file_id,
      us_tn_SupervisionPlan.is_deleted]
    sorts: [us_tn_SupervisionPlan.PlanStartDate__raw]
    note_display: hover
    note_text: "This table contains one occurance for each plan of supervision entered for an offender."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 144
    col: 0
    width: 24
    height: 6

  - name: Violations
    title: Violations
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_Violations.primary_key,
      us_tn_Violations.TriggerNumber,
      us_tn_Violations.OffenderID,
      us_tn_Violations.ContactNoteDate__raw,
      us_tn_Violations.ContactNoteTime,
      us_tn_Violations.ContactNoteType,
      us_tn_Violations.LastUpdateUserId,
      us_tn_Violations.file_id,
      us_tn_Violations.is_deleted]
    sorts: [us_tn_Violations.ContactNoteDate__raw]
    note_display: hover
    note_text: "Records formal supervision violation events for offenders in Tennessee, where each row is a contact note of a violation type (e.g., VWAR for violation warning, VRPT for violation report). Linked to sanctions via TriggerNumber."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 150
    col: 0
    width: 24
    height: 6

  - name: STG_GANG_AFFILIATION
    title: STG_GANG_AFFILIATION
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_STG_GANG_AFFILIATION.primary_key,
      us_tn_STG_GANG_AFFILIATION.GANG_AFF_ID,
      us_tn_STG_GANG_AFFILIATION.PERSON_ID,
      us_tn_STG_GANG_AFFILIATION.GANG_ID,
      us_tn_STG_GANG_AFFILIATION.AFFILIATION_ID,
      us_tn_STG_GANG_AFFILIATION.AFFILIATION_TYPE_ID,
      us_tn_STG_GANG_AFFILIATION.STG_ID,
      us_tn_STG_GANG_AFFILIATION.STG_AFFILIATION_ID,
      us_tn_STG_GANG_AFFILIATION.STG_AFFILIATION_TYPE_ID,
      us_tn_STG_GANG_AFFILIATION.NICKNAME,
      us_tn_STG_GANG_AFFILIATION.EVER_MEMBER_GANG,
      us_tn_STG_GANG_AFFILIATION.MEMBER_STREET_OR_DOC,
      us_tn_STG_GANG_AFFILIATION.SERVED_SENTENCE_DOC,
      us_tn_STG_GANG_AFFILIATION.ACTIVE_MEMBER,
      us_tn_STG_GANG_AFFILIATION.TATTOOS,
      us_tn_STG_GANG_AFFILIATION.STG_DASHBOARD_FLAG,
      us_tn_STG_GANG_AFFILIATION.ADDITIONAL_INFO,
      us_tn_STG_GANG_AFFILIATION.CREATE_USERID,
      us_tn_STG_GANG_AFFILIATION.CREATE_DTM__raw,
      us_tn_STG_GANG_AFFILIATION.UPDT_USERID,
      us_tn_STG_GANG_AFFILIATION.UPDT_DTM__raw,
      us_tn_STG_GANG_AFFILIATION.ACTIVE_FLAG,
      us_tn_STG_GANG_AFFILIATION.CHANGE_ID,
      us_tn_STG_GANG_AFFILIATION.ENROLLEMENT_DECISION,
      us_tn_STG_GANG_AFFILIATION.APPROVEMENT_DATE__raw,
      us_tn_STG_GANG_AFFILIATION.APPROVED_BY,
      us_tn_STG_GANG_AFFILIATION.ENROLLEMENT_REQ_SUBMITTED,
      us_tn_STG_GANG_AFFILIATION.AFFILIATION_FACTIONSET_TYPE_ID,
      us_tn_STG_GANG_AFFILIATION.AFFILIATION_RANKROLE_TYPE_ID,
      us_tn_STG_GANG_AFFILIATION.AFFILIATION_WHEREDIDYOUJOIN_TYPE_ID,
      us_tn_STG_GANG_AFFILIATION.STG_AFFILIATION_FACTIONSET_TYPE_ID,
      us_tn_STG_GANG_AFFILIATION.STG_AFFILIATION_RANKROLE_TYPE_ID,
      us_tn_STG_GANG_AFFILIATION.STG_AFFILIATION_WHEREDIDYOUJOIN_TYPE_ID,
      us_tn_STG_GANG_AFFILIATION.file_id,
      us_tn_STG_GANG_AFFILIATION.is_deleted]
    sorts: [us_tn_STG_GANG_AFFILIATION.CREATE_DTM__raw]
    note_display: hover
    note_text: "Security threat group affiliations recorded for a person. 10 of 32 columns have no comment in the MiCase data dictionary and are left undocumented here."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 156
    col: 0
    width: 24
    height: 6

  - name: front_end_classification_scores
    title: front_end_classification_scores
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_front_end_classification_scores.primary_key,
      us_tn_front_end_classification_scores.OFFENDERID,
      us_tn_front_end_classification_scores.ClassificationType,
      us_tn_front_end_classification_scores.ClassificationFormType,
      us_tn_front_end_classification_scores.LastClassificationDate__raw,
      us_tn_front_end_classification_scores.AssessmentDate__raw,
      us_tn_front_end_classification_scores.TrusteeFlag,
      us_tn_front_end_classification_scores.Question1,
      us_tn_front_end_classification_scores.Question1_notes,
      us_tn_front_end_classification_scores.Question2,
      us_tn_front_end_classification_scores.Question2_notes,
      us_tn_front_end_classification_scores.Question3,
      us_tn_front_end_classification_scores.Question3_notes,
      us_tn_front_end_classification_scores.Question4,
      us_tn_front_end_classification_scores.Question4_notes,
      us_tn_front_end_classification_scores.Question5,
      us_tn_front_end_classification_scores.Question5_notes,
      us_tn_front_end_classification_scores.Question6,
      us_tn_front_end_classification_scores.Question6_notes,
      us_tn_front_end_classification_scores.Question7,
      us_tn_front_end_classification_scores.Question7_notes,
      us_tn_front_end_classification_scores.DateOfApprovalAndEntry_CAF__raw,
      us_tn_front_end_classification_scores.Trustee_Question1,
      us_tn_front_end_classification_scores.Trustee_Question2,
      us_tn_front_end_classification_scores.Trustee_Question3,
      us_tn_front_end_classification_scores.Trustee_Question4,
      us_tn_front_end_classification_scores.Trustee_Question5,
      us_tn_front_end_classification_scores.Trustee_Question6,
      us_tn_front_end_classification_scores.Trustee_Question7,
      us_tn_front_end_classification_scores.Trustee_Question8,
      us_tn_front_end_classification_scores.Trustee_Question9,
      us_tn_front_end_classification_scores.Trustee_Question10,
      us_tn_front_end_classification_scores.Trustee_Question11,
      us_tn_front_end_classification_scores.Trustee_Question12,
      us_tn_front_end_classification_scores.Trustee_Question13,
      us_tn_front_end_classification_scores.DateOfApprovalAndEntry_Trustee__raw,
      us_tn_front_end_classification_scores.OverallScore,
      us_tn_front_end_classification_scores.ScoredCustodyLevel,
      us_tn_front_end_classification_scores.CounselorRecommendedOverride,
      us_tn_front_end_classification_scores.CounselorRecommendedCustodyLevel,
      us_tn_front_end_classification_scores.FinalOverrideCode,
      us_tn_front_end_classification_scores.FinalCustodyLevel,
      us_tn_front_end_classification_scores.TrusteeApprovedOrDenied,
      us_tn_front_end_classification_scores.TrusteeEligible,
      us_tn_front_end_classification_scores.TrusteeDenialReasons,
      us_tn_front_end_classification_scores.Warden_TrusteeSignaturesAcquired,
      us_tn_front_end_classification_scores.Warden_TrusteeSignaturesAcquiredDate__raw,
      us_tn_front_end_classification_scores.ContractMonitor_TrusteeSignaturesAcquired,
      us_tn_front_end_classification_scores.ContractMonitor_TrusteeSignaturesAcquiredDate__raw,
      us_tn_front_end_classification_scores.AC_TrusteeSignaturesAcquired,
      us_tn_front_end_classification_scores.AC_TrusteeSignaturesAcquiredDate__raw,
      us_tn_front_end_classification_scores.ChiefCounselorFinalizingForm,
      us_tn_front_end_classification_scores.TrusteeChecklistComplete,
      us_tn_front_end_classification_scores.DateOfFinalApprovalAndEntry__raw,
      us_tn_front_end_classification_scores.LastModifiedBy,
      us_tn_front_end_classification_scores.LastModifiedDate__raw,
      us_tn_front_end_classification_scores.UpdatedFields,
      us_tn_front_end_classification_scores.SummaryTrusteeEverConvictedOfFirstDegreeMurder,
      us_tn_front_end_classification_scores.SummaryTrusteeServingLifeSentence,
      us_tn_front_end_classification_scores.SummaryTrusteeMoreThan10YearRemaining,
      us_tn_front_end_classification_scores.SummaryTrusteeAllNoTrusteeCompleted,
      us_tn_front_end_classification_scores.TrusteeFormVersion,
      us_tn_front_end_classification_scores.Trustee_Has10YearsOrLessRemaining,
      us_tn_front_end_classification_scores.Trustee_NotConvictedOfFirstDegreeMurder,
      us_tn_front_end_classification_scores.Trustee_NotServingForSexualOffense,
      us_tn_front_end_classification_scores.Trustee_NotConvictedOfViolentOffenseOr12MonthsInCustody,
      us_tn_front_end_classification_scores.Trustee_NotOnClinicalAlertStatus,
      us_tn_front_end_classification_scores.Trustee_NotOnLevelOfCare3Or4Or5,
      us_tn_front_end_classification_scores.Trustee_NoViolentFelonyConvictionPast5YearsIncarceration,
      us_tn_front_end_classification_scores.Trustee_NoEscapeFromMediumCloseMaxPast10Years,
      us_tn_front_end_classification_scores.Trustee_NoEscapeFromLowTrusteePast5Years,
      us_tn_front_end_classification_scores.Trustee_NoAssaultiveDisciplinaryWithSeriousInjuryLast5Years,
      us_tn_front_end_classification_scores.Trustee_NoDetainersOrWarrants,
      us_tn_front_end_classification_scores.Trustee_NoPendingFelonyCharges,
      us_tn_front_end_classification_scores.Trustee_NoPendingImmigrationActions,
      us_tn_front_end_classification_scores.Trustee_NoAssaultiveDisciplinaryWithSeriousInjuryOver5YearsAgo,
      us_tn_front_end_classification_scores.Trustee_NotScoredHighForViolence,
      us_tn_front_end_classification_scores.Trustee_Has7YearsOrLessRemaining,
      us_tn_front_end_classification_scores.TrusteeOutcome,
      us_tn_front_end_classification_scores.TrusteeAnnexOutcome,
      us_tn_front_end_classification_scores.TrusteeDenialNotes,
      us_tn_front_end_classification_scores.TrusteeNotesForWarden,
      us_tn_front_end_classification_scores.Warden_TrusteeApproved,
      us_tn_front_end_classification_scores.Warden_AnnexApproved,
      us_tn_front_end_classification_scores.ContractMonitor_TrusteeApproved,
      us_tn_front_end_classification_scores.AC_TrusteeApproved,
      us_tn_front_end_classification_scores.file_id,
      us_tn_front_end_classification_scores.is_deleted]
    sorts: [us_tn_front_end_classification_scores.LastClassificationDate__raw]
    note_display: hover
    note_text: "This file stores user input from TN completing RCAF/DCAF assessments."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 162
    col: 0
    width: 24
    height: 6

  - name: MEA_PROFILES
    title: MEA_PROFILES
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_MEA_PROFILES.primary_key,
      us_tn_MEA_PROFILES.USERID,
      us_tn_MEA_PROFILES.FIRSTNAME,
      us_tn_MEA_PROFILES.MIDDLENAME,
      us_tn_MEA_PROFILES.SURNAME,
      us_tn_MEA_PROFILES.EMAIL,
      us_tn_MEA_PROFILES.DAYTEL,
      us_tn_MEA_PROFILES.EVENINGTEL,
      us_tn_MEA_PROFILES.MOBILE,
      us_tn_MEA_PROFILES.CONTACTID,
      us_tn_MEA_PROFILES.MESSAGES_ON,
      us_tn_MEA_PROFILES.CULTURE,
      us_tn_MEA_PROFILES.AQ_SEARCH_CRITERIA,
      us_tn_MEA_PROFILES.JOB_CLASSIFICATION_ID,
      us_tn_MEA_PROFILES.IS_ACTIVE,
      us_tn_MEA_PROFILES.IS_CC_USER,
      us_tn_MEA_PROFILES.APP_AREA_ID,
      us_tn_MEA_PROFILES.LICENSE_TREATMENT_NUMBER,
      us_tn_MEA_PROFILES.STAFF_ID,
      us_tn_MEA_PROFILES.EMAIL_2,
      us_tn_MEA_PROFILES.file_id,
      us_tn_MEA_PROFILES.is_deleted]
    sorts: [us_tn_MEA_PROFILES.USERID]
    note_display: hover
    note_text: "Profile details for MiCase application users (staff), including name and contact info. Extends MEA_USERS via USERID."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 168
    col: 0
    width: 24
    height: 6

  - name: CC_EPISODE
    title: CC_EPISODE
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_CC_EPISODE.primary_key,
      us_tn_CC_EPISODE.CC_ID,
      us_tn_CC_EPISODE.CC_NUMBER,
      us_tn_CC_EPISODE.PERSON_ID,
      us_tn_CC_EPISODE.DOC_ID,
      us_tn_CC_EPISODE.STATUS_ID,
      us_tn_CC_EPISODE.CC_START_DATE__raw,
      us_tn_CC_EPISODE.CC_END_DATE__raw,
      us_tn_CC_EPISODE.CHANGE_ID,
      us_tn_CC_EPISODE.CREATE_USERID,
      us_tn_CC_EPISODE.CREATE_DTM__raw,
      us_tn_CC_EPISODE.UPDT_USERID,
      us_tn_CC_EPISODE.UPDT_DTM__raw,
      us_tn_CC_EPISODE.ACTIVE_FLAG,
      us_tn_CC_EPISODE.OFFENDER_TYPE_ID,
      us_tn_CC_EPISODE.RELEASE_DATE__raw,
      us_tn_CC_EPISODE.RISK_LEVEL_ID,
      us_tn_CC_EPISODE.SUPERVISION_LEVEL_ID,
      us_tn_CC_EPISODE.file_id,
      us_tn_CC_EPISODE.is_deleted]
    sorts: [us_tn_CC_EPISODE.CC_START_DATE__raw]
    note_display: hover
    note_text: "Community corrections (CC) episode table, keyed on CC_ID, conceptually parallel to the already-documented CS_EPISODE (the community supervision/DPP episode table) but structurally distinct — it carries its own start/end date pair and offender-type/risk-level lookups rather than CS_EPISODE's interview/review workflow columns.  File description is Claude inference/placeholder. TODO(TN-2078): confirm and expand.  Irregularities (144,078 sample rows, the full initial dump): STATUS_ID takes exactly 2 values, 455551 (139,214 rows) and 455550 (4,864 rows); 455551's row count matches CC_END_DATE's populated count exactly, suggesting 455551 means \"closed\" and 455550 means \"active/open.\" The only 2 rows with a populated RELEASE_DATE, SUPERVISION_LEVEL_ID, and CHANGE_ID are both STATUS_ID 455550 rows with a CREATE_DTM of 2026-09-04 and RELEASE_DATE identical to CC_START_DATE — these look like anomalous or test records rather than representative data. OFFENDER_TYPE_ID and RISK_LEVEL_ID are empty on every row. This is an initial MiCase transfer and may be truncated, incomplete, or wrong."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 174
    col: 0
    width: 24
    height: 6

  - name: CC_INTAKE_ASSIGNMENT
    title: CC_INTAKE_ASSIGNMENT
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_CC_INTAKE_ASSIGNMENT.primary_key,
      us_tn_CC_INTAKE_ASSIGNMENT.INTAKE_ASSIGNMENT_ID,
      us_tn_CC_INTAKE_ASSIGNMENT.AGENT_ID,
      us_tn_CC_INTAKE_ASSIGNMENT.CC_ID,
      us_tn_CC_INTAKE_ASSIGNMENT.PERSON_ID,
      us_tn_CC_INTAKE_ASSIGNMENT.DOC_ID,
      us_tn_CC_INTAKE_ASSIGNMENT.CC_SITE_ID,
      us_tn_CC_INTAKE_ASSIGNMENT.ASSIGNED_FROM__raw,
      us_tn_CC_INTAKE_ASSIGNMENT.ASSIGNED_TO__raw,
      us_tn_CC_INTAKE_ASSIGNMENT.BEGIN_REASON_ID,
      us_tn_CC_INTAKE_ASSIGNMENT.REASSIGNMENT_PERIOD_ID,
      us_tn_CC_INTAKE_ASSIGNMENT.CHANGE_ID,
      us_tn_CC_INTAKE_ASSIGNMENT.CREATE_USERID,
      us_tn_CC_INTAKE_ASSIGNMENT.CREATE_DTM__raw,
      us_tn_CC_INTAKE_ASSIGNMENT.UPDT_USERID,
      us_tn_CC_INTAKE_ASSIGNMENT.UPDT_DTM__raw,
      us_tn_CC_INTAKE_ASSIGNMENT.ACTIVE_FLAG,
      us_tn_CC_INTAKE_ASSIGNMENT.file_id,
      us_tn_CC_INTAKE_ASSIGNMENT.is_deleted]
    sorts: [us_tn_CC_INTAKE_ASSIGNMENT.ASSIGNED_FROM__raw]
    note_display: hover
    note_text: "Assignment of a person's community corrections (CC) intake episode to an agent, tracking who is assigned to the case and over what date range — the CC_* analog of the already-documented CS_INTAKE_ASSIGNMENT (the community supervision/DPP analog), whose inferred column descriptions are reused here for the matching columns.  File description is Claude inference/placeholder, cross-referenced against CS_INTAKE_ASSIGNMENT (itself unconfirmed). TODO(TN-2078): confirm and expand.  Irregularities (2,650,871 sample rows, the full initial dump): all but 6 rows look like migration-generated placeholder data — CREATE_USERID and UPDT_USERID are the literal value \"2\" and CHANGE_ID is the literal value \"1\" on 2,650,865-2,650,868 of 2,650,871 rows. The remaining 6 rows are 3 matched pairs that together show a genuine reassignment workflow: for CC_ID values 108630, 25037, and 85622, one row has ACTIVE_FLAG \"N\" with a populated ASSIGNED_TO closing out an old assignment, and a second row (the only 3 rows with AGENT_ID, CC_SITE_ID, and BEGIN_REASON_ID populated) opens a new assignment at the same timestamp with a real CREATE_USERID/UPDT_USERID (46500, 47978, or 1558772) instead of the placeholder \"2\" — this pair is the clearest evidence in this batch for what a genuine (non-migration) row looks like. REASSIGNMENT_PERIOD_ID is empty on every row, matching the same finding on CS_INTAKE_ASSIGNMENT.REASSIGNMENT_PERIOD_ID. This is an initial MiCase transfer and may be truncated, incomplete, or wrong."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 180
    col: 0
    width: 24
    height: 6

  - name: CD_DRUG_SCREENING
    title: CD_DRUG_SCREENING
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_CD_DRUG_SCREENING.primary_key,
      us_tn_CD_DRUG_SCREENING.DRUG_SCREENING_ID,
      us_tn_CD_DRUG_SCREENING.DOC_ID,
      us_tn_CD_DRUG_SCREENING.SCREENING_REASON_ID,
      us_tn_CD_DRUG_SCREENING.SCREENING_DATE_TIME__raw,
      us_tn_CD_DRUG_SCREENING.SCREENING_TYPE_ID,
      us_tn_CD_DRUG_SCREENING.CONDUCTED_BY_ID,
      us_tn_CD_DRUG_SCREENING.SUBMITTED_BY_ID,
      us_tn_CD_DRUG_SCREENING.SUBMIT_DATE__raw,
      us_tn_CD_DRUG_SCREENING.CREATE_USERID,
      us_tn_CD_DRUG_SCREENING.CREATE_DTM__raw,
      us_tn_CD_DRUG_SCREENING.UPDT_DTM__raw,
      us_tn_CD_DRUG_SCREENING.UPDT_USERID,
      us_tn_CD_DRUG_SCREENING.ACTIVE_FLAG,
      us_tn_CD_DRUG_SCREENING.IS_POSITIVE,
      us_tn_CD_DRUG_SCREENING.REMOVED_BY_ID,
      us_tn_CD_DRUG_SCREENING.REMOVED_DATE__raw,
      us_tn_CD_DRUG_SCREENING.TEST_RESULT_ID,
      us_tn_CD_DRUG_SCREENING.LAB_TEST_DATE__raw,
      us_tn_CD_DRUG_SCREENING.LAB_TEST_TYPE_ID,
      us_tn_CD_DRUG_SCREENING.LAB_RESULT_ID,
      us_tn_CD_DRUG_SCREENING.LAB_SUBSTANCE_DETECTED,
      us_tn_CD_DRUG_SCREENING.LAB_AMOUNT_DETECTED,
      us_tn_CD_DRUG_SCREENING.PERSON_ID,
      us_tn_CD_DRUG_SCREENING.file_id,
      us_tn_CD_DRUG_SCREENING.is_deleted]
    sorts: [us_tn_CD_DRUG_SCREENING.SCREENING_DATE_TIME__raw]
    note_display: hover
    note_text: "Drug screening tests administered to a person. Successor to the TOMIS 1.0 DrugTest table."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 186
    col: 0
    width: 24
    height: 6

  - name: CS_EPISODE
    title: CS_EPISODE
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_CS_EPISODE.primary_key,
      us_tn_CS_EPISODE.DPP_ID,
      us_tn_CS_EPISODE.PERSON_ID,
      us_tn_CS_EPISODE.DPP_NUMBER,
      us_tn_CS_EPISODE.CASE_TYPE,
      us_tn_CS_EPISODE.INTERVIEW_DATE__raw,
      us_tn_CS_EPISODE.REVIEWER_ID,
      us_tn_CS_EPISODE.STATUS_ID,
      us_tn_CS_EPISODE.CHANGE_ID,
      us_tn_CS_EPISODE.TRACKING_NUMBER,
      us_tn_CS_EPISODE.INTERVIEW_STATUS_ID,
      us_tn_CS_EPISODE.DATE_COMPLETED__raw,
      us_tn_CS_EPISODE.DATE_RECEIVED__raw,
      us_tn_CS_EPISODE.ECC_ELIGIBILITY_STATUS,
      us_tn_CS_EPISODE.ECC_ABATEMENT_DATE__raw,
      us_tn_CS_EPISODE.ECC_ABATEMENT_DATE_DENIED__raw,
      us_tn_CS_EPISODE.COURT_TITLE,
      us_tn_CS_EPISODE.COURT_FIRST_NAME,
      us_tn_CS_EPISODE.COURT_MIDDLE_NAME,
      us_tn_CS_EPISODE.COURT_LAST_NAME,
      us_tn_CS_EPISODE.COURT_SUFFIX,
      us_tn_CS_EPISODE.COURT_DATE_OF_BIRTH__raw,
      us_tn_CS_EPISODE.SUPERVISION_LEVEL_ID,
      us_tn_CS_EPISODE.SUPERVISION_LEVEL_STARTDATE__raw,
      us_tn_CS_EPISODE.SUPERVISION_LEVEL_ENDDATE__raw,
      us_tn_CS_EPISODE.RELEASE_TYPE_ID,
      us_tn_CS_EPISODE.CREATE_USERID,
      us_tn_CS_EPISODE.CREATE_DTM__raw,
      us_tn_CS_EPISODE.UPDT_DTM__raw,
      us_tn_CS_EPISODE.UPDT_USERID,
      us_tn_CS_EPISODE.ACTIVE_FLAG,
      us_tn_CS_EPISODE.LAST_CONTACT_DATE__raw,
      us_tn_CS_EPISODE.EPISODE_TYPE_ID,
      us_tn_CS_EPISODE.file_id,
      us_tn_CS_EPISODE.is_deleted]
    sorts: [us_tn_CS_EPISODE.INTERVIEW_DATE__raw]
    note_display: hover
    note_text: "Community supervision (\"DPP\" — Diversion/Probation/Parole) episode table, keyed on DPP_ID. Many other MiCase tables (IN_EPISODE, V4P_SUBJECT_ATTRIBUTE, V4P_RNA_ASSESSMENT, the CS_OMS_* family, PM_MOVEMENT_CODES, PM_INMATE_TRAFFIC_HISTORY added in this same batch, and others) reference DPP_ID as a foreign key to this table, which previously had no raw data config anywhere in this repo.  One row per DPP_ID, holding only the episode's CURRENT state -- confirmed via full population query (991,075 rows = 991,075 distinct DPP_ID), 2026-11-23. Prior supervision-level values live only in CS_OMS_SUP_LEVEL_HIST, never duplicated here; see that table's file_description for the chaining mechanism and its own date-reliability caveats.  SUPERVISION_LEVEL_STARTDATE does NOT track the current level's own start despite its name -- 99.9% of rows (990,150/991,068) have it exactly equal to this row's own CREATE_DTM, i.e. it is effectively \"episode creation date\" and does not move when CS_OMS_SUP_LEVEL_HIST records a later level change. SUPERVISION_LEVEL_ENDDATE tracks episode CLOSURE, not the current level's own end: populated on 100% of CLOSE-status rows (917,947/917,947) versus 0.01% of ACTIVE-status rows (7/73,128), and always at or after the episode's last CS_OMS_SUP_LEVEL_HIST change event (95.9% strictly after, 4.0% same day). Build level-change timelines from CS_OMS_SUP_LEVEL_HIST.CREATE_DTM, not these two columns. Confirmed 2026-11-23.  Irregularities: CASE_TYPE, INTERVIEW_DATE, REVIEWER_ID, TRACKING_NUMBER, INTERVIEW_STATUS_ID, DATE_COMPLETED, DATE_RECEIVED, and LAST_CONTACT_DATE are entirely empty across all 991,075 rows (confirmed at full population scale, not just the original single-sample-row observation) -- MiCase does not appear to populate these for TN. ACTIVE_FLAG is \"Y\" on every row and is not useful for filtering. COURT_FIRST_NAME/COURT_LAST_NAME are sparsely populated (325/991,075, 0.03%), COURT_MIDDLE_NAME on 105, COURT_SUFFIX on 3; COURT_TITLE and COURT_DATE_OF_BIRTH remain fully empty. STATUS_ID resolves via LOOKUPS to exactly two values: 8333/CLS/\"CLOSE\" (917,947 rows) and 8332/ACT/\"ACTIVE\" (73,128 rows).  TODO(TN-2078): confirm and expand remaining unconfirmed fields (DPP_ID, DPP_NUMBER, CHANGE_ID, RELEASE_TYPE_ID, EPISODE_TYPE_ID, the user-id columns, CASE_TYPE and the other empty columns above, the ECC_* fields, the COURT_* fields). This is an initial MiCase transfer and may still be truncated, incomplete, or wrong."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 192
    col: 0
    width: 24
    height: 6

  - name: CS_INTAKE_ASSIGNMENT
    title: CS_INTAKE_ASSIGNMENT
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_CS_INTAKE_ASSIGNMENT.primary_key,
      us_tn_CS_INTAKE_ASSIGNMENT.INTAKE_ASSIGNMENT_ID,
      us_tn_CS_INTAKE_ASSIGNMENT.AGENT_ID,
      us_tn_CS_INTAKE_ASSIGNMENT.DPP_ID,
      us_tn_CS_INTAKE_ASSIGNMENT.ASSIGNED_FROM__raw,
      us_tn_CS_INTAKE_ASSIGNMENT.ASSIGNED_TO__raw,
      us_tn_CS_INTAKE_ASSIGNMENT.REASSIGNMENT_PERIOD_ID,
      us_tn_CS_INTAKE_ASSIGNMENT.CHANGE_ID,
      us_tn_CS_INTAKE_ASSIGNMENT.OFFICE_LOCATION_ID,
      us_tn_CS_INTAKE_ASSIGNMENT.CREATE_USERID,
      us_tn_CS_INTAKE_ASSIGNMENT.CREATE_DTM__raw,
      us_tn_CS_INTAKE_ASSIGNMENT.UPDT_DTM__raw,
      us_tn_CS_INTAKE_ASSIGNMENT.UPDT_USERID,
      us_tn_CS_INTAKE_ASSIGNMENT.ACTIVE_FLAG,
      us_tn_CS_INTAKE_ASSIGNMENT.DOC_ID,
      us_tn_CS_INTAKE_ASSIGNMENT.PERSON_ID,
      us_tn_CS_INTAKE_ASSIGNMENT.BEGIN_REASON_ID,
      us_tn_CS_INTAKE_ASSIGNMENT.file_id,
      us_tn_CS_INTAKE_ASSIGNMENT.is_deleted]
    sorts: [us_tn_CS_INTAKE_ASSIGNMENT.ASSIGNED_FROM__raw]
    note_display: hover
    note_text: "Assignment of a person's DPP (probation/parole) intake episode to a supervision agent, tracking who is assigned to the case and over what date range.  File description is Claude inference/placeholder. TODO(TN-2078): confirm and expand.  Irregularities (75,285 sample rows): ASSIGNED_TO and REASSIGNMENT_PERIOD_ID are empty on every row; BEGIN_REASON_ID and CHANGE_ID are populated on only 2 rows each; ACTIVE_FLAG is \"Y\" on every row. OFFICE_LOCATION_ID (FK to CS_OFFICE_LOCATION) references a table with no raw data config anywhere in this repo. This is an initial MiCase transfer and may be truncated, incomplete, or wrong."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 198
    col: 0
    width: 24
    height: 6

  - name: IN_EPISODE
    title: IN_EPISODE
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_IN_EPISODE.primary_key,
      us_tn_IN_EPISODE.DOC_ID,
      us_tn_IN_EPISODE.PERSON_ID,
      us_tn_IN_EPISODE.DOC_NUMBER,
      us_tn_IN_EPISODE.BOOKING_NUMBER,
      us_tn_IN_EPISODE.CHANGE_ID,
      us_tn_IN_EPISODE.INTERVIEW_STATUS_ID,
      us_tn_IN_EPISODE.SENTENCE_STATUS_ID,
      us_tn_IN_EPISODE.REASON_CONFINEMENT_ID,
      us_tn_IN_EPISODE.DO_NOT_DISCLOSE,
      us_tn_IN_EPISODE.HEADQUARTERS,
      us_tn_IN_EPISODE.EN_ROUTE,
      us_tn_IN_EPISODE.DOC_FACILITY_ID,
      us_tn_IN_EPISODE.RESTRICTIVE_STATUS_ID,
      us_tn_IN_EPISODE.RESTRICTIVE_STATUS_DATE__raw,
      us_tn_IN_EPISODE.PREV_RESTRIC_STATUS_ID,
      us_tn_IN_EPISODE.MPC_COUNTY_ID,
      us_tn_IN_EPISODE.JAIL_LOCATION_ID,
      us_tn_IN_EPISODE.PIA_LOCATION_ID,
      us_tn_IN_EPISODE.PIA_STATE_ID,
      us_tn_IN_EPISODE.ICC_TO_ID,
      us_tn_IN_EPISODE.SECURITY_LEVEL_ID,
      us_tn_IN_EPISODE.SECURITY_LEVEL_DATE__raw,
      us_tn_IN_EPISODE.CURRENT_STATUS_DATE__raw,
      us_tn_IN_EPISODE.IS_NO_TIME_CREDIT_RECORD,
      us_tn_IN_EPISODE.RETURN_TYPE_ID,
      us_tn_IN_EPISODE.DEMOGRAPHIC_COUNTY_ID,
      us_tn_IN_EPISODE.DEMOGRAPHIC_STATE_ID,
      us_tn_IN_EPISODE.OLD_REASON_CONFINEMENT_DESC,
      us_tn_IN_EPISODE.CR_END_DATE__raw,
      us_tn_IN_EPISODE.COURT_TITLE,
      us_tn_IN_EPISODE.COURT_FIRST_NAME,
      us_tn_IN_EPISODE.COURT_MIDDLE_NAME,
      us_tn_IN_EPISODE.COURT_LAST_NAME,
      us_tn_IN_EPISODE.COURT_SUFFIX,
      us_tn_IN_EPISODE.COURT_DATE_OF_BIRTH__raw,
      us_tn_IN_EPISODE.LAST_DATE_UPDATED__raw,
      us_tn_IN_EPISODE.ADMISSION_DATE__raw,
      us_tn_IN_EPISODE.INTAKE_COMPLETE_FLAG,
      us_tn_IN_EPISODE.ARS_NUMBER,
      us_tn_IN_EPISODE.CR_NUMBER,
      us_tn_IN_EPISODE.CREATE_USERID,
      us_tn_IN_EPISODE.CREATE_DTM__raw,
      us_tn_IN_EPISODE.UPDT_USERID,
      us_tn_IN_EPISODE.UPDT_DTM__raw,
      us_tn_IN_EPISODE.WORK_LEVEL_ID,
      us_tn_IN_EPISODE.DPP_ID,
      us_tn_IN_EPISODE.ADMISSION_TYPE,
      us_tn_IN_EPISODE.EPISODE_TYPE_ID,
      us_tn_IN_EPISODE.CASE_PLAN_CREDIT_TIME,
      us_tn_IN_EPISODE.IS_YIA_YN,
      us_tn_IN_EPISODE.file_id,
      us_tn_IN_EPISODE.is_deleted]
    sorts: [us_tn_IN_EPISODE.RESTRICTIVE_STATUS_DATE__raw]
    note_display: hover
    note_text: "A person's incarceration episode — the master record other MiCase tables reference via \"EPISODE ID. FOREIGN KEY WITH IN_EPISODE TABLE\" (DOC_ID). At least a dozen other files already in this repo carry that description pointing here, so this table is a significant hub in the MiCase schema.  File description is Claude inference/placeholder. TODO(TN-2078): confirm and expand.  Irregularities (763,781 sample rows): about half of the 48 columns are empty on every single row (BOOKING_NUMBER, INTERVIEW_STATUS_ID, REASON_CONFINEMENT_ID, DO_NOT_DISCLOSE, HEADQUARTERS, RESTRICTIVE_STATUS_ID and its DATE, PREV_RESTRIC_STATUS_ID, MPC_COUNTY_ID, JAIL_LOCATION_ID, PIA_LOCATION_ID, PIA_STATE_ID, ICC_TO_ID, SECURITY_LEVEL_ID and its DATE, IS_NO_TIME_CREDIT_RECORD, RETURN_TYPE_ID, DEMOGRAPHIC_COUNTY_ID, DEMOGRAPHIC_STATE_ID, OLD_REASON_CONFINEMENT_DESC, CR_END_DATE, COURT_TITLE, ARS_NUMBER, CR_NUMBER). EN_ROUTE is populated on only 56 rows. DOC_FACILITY_ID is populated on only 21.8% of rows. The COURT_FIRST_NAME / COURT_MIDDLE_NAME / COURT_LAST_NAME / COURT_DATE_OF_BIRTH columns are populated on about 80% of rows — despite the \"COURT_\" prefix these look more like a person's name/DOB as recorded on the committing court order than anything about the judge or court itself, but that's unconfirmed. This is an initial MiCase transfer and may be truncated, incomplete, or wrong."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 204
    col: 0
    width: 24
    height: 6

  - name: PM_INMATE_TRAFFIC_HISTORY
    title: PM_INMATE_TRAFFIC_HISTORY
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_PM_INMATE_TRAFFIC_HISTORY.primary_key,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.INMATE_TRAFFIC_HISTORY_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.DOC_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.MOVEMENT_DATE__raw,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.MOVEMENT_CODE_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.MOVEMENT_REASON_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.INTERNAL_MOVE_REASON_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.PRISON_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.UNIT_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.LOCATOR_CODE_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.BED_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.DESTINATION_LOCATOR_CODE,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.DESTINATION_COURT_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.DESTINATION_HOSPITAL_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.CREATE_USERID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.CREATE_DTM__raw,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.UPDT_USERID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.UPDT_DTM__raw,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.CHANGE_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.DPP_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.MOVEMENT_COMMENT,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.COUNTY_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.DESTINATION_OFFICE_LOCATION_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.STATE_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.EPISODE_TYPE_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.PERSON_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.CC_OFFICE_LOCATION_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.FROM_CC_OFFICE_LOCATION_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.FROM_OFFICE_LOCATION_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.JAIL_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.PRIOR_STATUS_ID,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.file_id,
      us_tn_PM_INMATE_TRAFFIC_HISTORY.is_deleted]
    sorts: [us_tn_PM_INMATE_TRAFFIC_HISTORY.MOVEMENT_DATE__raw]
    note_display: hover
    note_text: "Primary physical movement history for a person under DOC supervision."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 210
    col: 0
    width: 24
    height: 6

  - name: V4P_RNA_ASSESSMENT
    title: V4P_RNA_ASSESSMENT
    explore: us_tn_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_tn_V4P_RNA_ASSESSMENT.primary_key,
      us_tn_V4P_RNA_ASSESSMENT.ASSESSMENT_RESULT_ID,
      us_tn_V4P_RNA_ASSESSMENT.PERSON_ID,
      us_tn_V4P_RNA_ASSESSMENT.DOC_ID,
      us_tn_V4P_RNA_ASSESSMENT.V4P_PIN,
      us_tn_V4P_RNA_ASSESSMENT.V4P_ASSESSMENT_ID,
      us_tn_V4P_RNA_ASSESSMENT.ASSESSMENT_TITLE,
      us_tn_V4P_RNA_ASSESSMENT.ASSESSMENT_TYPE,
      us_tn_V4P_RNA_ASSESSMENT.V4P_DATE_CREATED__raw,
      us_tn_V4P_RNA_ASSESSMENT.DATE_ASSIGNED__raw,
      us_tn_V4P_RNA_ASSESSMENT.DATE_COMPLETED__raw,
      us_tn_V4P_RNA_ASSESSMENT.RISK_LEVEL,
      us_tn_V4P_RNA_ASSESSMENT.QUESTION_RESPONSES_JSON,
      us_tn_V4P_RNA_ASSESSMENT.PROPERTIES_JSON,
      us_tn_V4P_RNA_ASSESSMENT.ASSIGNED_BY_EXTERNAL_ID,
      us_tn_V4P_RNA_ASSESSMENT.COMPLETED_BY_EXTERNAL_ID,
      us_tn_V4P_RNA_ASSESSMENT.RESULT_JSON,
      us_tn_V4P_RNA_ASSESSMENT.VASOR_SCORE,
      us_tn_V4P_RNA_ASSESSMENT.TCUDS_SCORE,
      us_tn_V4P_RNA_ASSESSMENT.FACILITY_ID,
      us_tn_V4P_RNA_ASSESSMENT.LAST_MODIFIED_BY,
      us_tn_V4P_RNA_ASSESSMENT.LAST_MODIFIED_ON__raw,
      us_tn_V4P_RNA_ASSESSMENT.STRONG_R_RECOMMENDED,
      us_tn_V4P_RNA_ASSESSMENT.ACTIVE_FLAG,
      us_tn_V4P_RNA_ASSESSMENT.CREATED_DATE__raw,
      us_tn_V4P_RNA_ASSESSMENT.CREATED_BY_ID,
      us_tn_V4P_RNA_ASSESSMENT.UPDATED_DATE__raw,
      us_tn_V4P_RNA_ASSESSMENT.UPDATED_BY_ID,
      us_tn_V4P_RNA_ASSESSMENT.FELONY_SCORE,
      us_tn_V4P_RNA_ASSESSMENT.SUBJECT_GENDER,
      us_tn_V4P_RNA_ASSESSMENT.LOW_COMPLIANT_ELIGIBLE,
      us_tn_V4P_RNA_ASSESSMENT.DPP_ID,
      us_tn_V4P_RNA_ASSESSMENT.UNASSIGNED_DATE__raw,
      us_tn_V4P_RNA_ASSESSMENT.UNASSIGNED_BY_EXTERNAL_ID,
      us_tn_V4P_RNA_ASSESSMENT.UNASSIGN_REASON,
      us_tn_V4P_RNA_ASSESSMENT.UNASSIGNED_JSON,
      us_tn_V4P_RNA_ASSESSMENT.file_id,
      us_tn_V4P_RNA_ASSESSMENT.is_deleted]
    sorts: [us_tn_V4P_RNA_ASSESSMENT.V4P_DATE_CREATED__raw]
    note_display: hover
    note_text: "Risk and needs assessment results from Vant4ge, the third-party risk/needs-assessment and case-planning platform MiCase integrates with (\"V4P\" is Vant4ge — confirmed by the user 2026-08-27). Column names reference specific assessment instruments (VASOR_SCORE — Vermont Assessment of Sex Offender Risk; TCUDS_SCORE — TCU Drug Screen; STRONG_R_RECOMMENDED — the STRONG-R risk/needs tool).  File description is Claude inference/placeholder. TODO(TN-2078): confirm and expand.  Irregularities: only 90 sample rows. CREATED_BY_ID and UPDATED_BY_ID are empty on every row (ASSIGNED_BY_EXTERNAL_ID / COMPLETED_BY_EXTERNAL_ID / LAST_MODIFIED_BY appear to be the populated equivalents instead). UNASSIGNED_DATE, UNASSIGNED_BY_EXTERNAL_ID, UNASSIGN_REASON, and UNASSIGNED_JSON are empty on every row. DOC_ID references IN_EPISODE and DPP_ID references CS_EPISODE. This is an initial MiCase transfer and may be truncated, incomplete, or wrong."
    listen: 
      View Type: us_tn_OffenderName.view_type
      US_TN_STAFF_USERID: us_tn_MEA_PROFILES.USERID
      US_TN_DOC: us_tn_OffenderName.OffenderID
      US_TN_PERSON_ID: us_tn_PERSON.PERSON_ID
    row: 216
    col: 0
    width: 24
    height: 6

