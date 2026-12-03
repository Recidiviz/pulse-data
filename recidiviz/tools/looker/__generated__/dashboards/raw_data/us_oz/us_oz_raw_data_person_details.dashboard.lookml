# This file was automatically generated using a pulse-data script.
# To regenerate, see `recidiviz/tools/looker/raw_data/person_details_dashboard_generator.py`.

- dashboard: us_oz_raw_data_person_details
  title: Oz Raw Data Person Details
  description: For examining individuals in US_OZ's raw data tables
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
    explore: us_oz_raw_data
    field: us_oz_hw_people.view_type

  - name: US_OZ_HG_ID
    title: US_OZ_HG_ID
    type: field_filter
    default_value: ""
    allow_multiple_values: true
    required: false
    ui_config: 
      type: tag_list
      display: popover
    model: "@{model_name}"
    explore: us_oz_raw_data
    field: us_oz_hunger_games_people.id

  - name: US_OZ_HW_PERSON_ID
    title: US_OZ_HW_PERSON_ID
    type: field_filter
    default_value: ""
    allow_multiple_values: true
    required: false
    ui_config: 
      type: tag_list
      display: popover
    model: "@{model_name}"
    explore: us_oz_raw_data
    field: us_oz_hw_people.ID

  - name: US_OZ_LOTR_ID
    title: US_OZ_LOTR_ID
    type: field_filter
    default_value: ""
    allow_multiple_values: true
    required: false
    ui_config: 
      type: tag_list
      display: popover
    model: "@{model_name}"
    explore: us_oz_raw_data
    field: us_oz_lotr_fellowship.ID

  elements:
  - name: hw_people
    title: hw_people
    explore: us_oz_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_oz_hw_people.primary_key,
      us_oz_hw_people.ID,
      us_oz_hw_people.FirstName,
      us_oz_hw_people.LastName,
      us_oz_hw_people.StartDate__raw,
      us_oz_hw_people.file_id,
      us_oz_hw_people.is_deleted]
    sorts: [us_oz_hw_people.StartDate__raw]
    note_display: hover
    note_text: "People in Oz. This file contains  information about people's first and last names, as well as their start date."
    listen: 
      View Type: us_oz_hw_people.view_type
      US_OZ_HG_ID: us_oz_hunger_games_people.id
      US_OZ_HW_PERSON_ID: us_oz_hw_people.ID
      US_OZ_LOTR_ID: us_oz_lotr_fellowship.ID
    row: 0
    col: 0
    width: 24
    height: 6

  - name: lotr_fellowship
    title: lotr_fellowship
    explore: us_oz_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_oz_lotr_fellowship.primary_key,
      us_oz_lotr_fellowship.ID,
      us_oz_lotr_fellowship.FirstName,
      us_oz_lotr_fellowship.LastName,
      us_oz_lotr_fellowship.StartDate__raw,
      us_oz_lotr_fellowship.file_id,
      us_oz_lotr_fellowship.is_deleted]
    sorts: [us_oz_lotr_fellowship.StartDate__raw]
    note_display: hover
    note_text: "Contains information about members of the Fellowship of the Ring."
    listen: 
      View Type: us_oz_hw_people.view_type
      US_OZ_HG_ID: us_oz_hunger_games_people.id
      US_OZ_HW_PERSON_ID: us_oz_hw_people.ID
      US_OZ_LOTR_ID: us_oz_lotr_fellowship.ID
    row: 6
    col: 0
    width: 24
    height: 6

  - name: hunger_games_people
    title: hunger_games_people
    explore: us_oz_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_oz_hunger_games_people.primary_key,
      us_oz_hunger_games_people.id,
      us_oz_hunger_games_people.last_name,
      us_oz_hunger_games_people.first_name,
      us_oz_hunger_games_people.file_id,
      us_oz_hunger_games_people.is_deleted]
    sorts: [us_oz_hunger_games_people.id]
    note_display: hover
    note_text: "Contains information about folks who were unfortunate enough to participate in the  hunger games. Each row defines a person."
    listen: 
      View Type: us_oz_hw_people.view_type
      US_OZ_HG_ID: us_oz_hunger_games_people.id
      US_OZ_HW_PERSON_ID: us_oz_hw_people.ID
      US_OZ_LOTR_ID: us_oz_lotr_fellowship.ID
    row: 12
    col: 0
    width: 24
    height: 6

  - name: hw_cafeteria
    title: hw_cafeteria
    explore: us_oz_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_oz_hw_cafeteria.primary_key,
      us_oz_hw_cafeteria.ID,
      us_oz_hw_cafeteria.PersonID,
      us_oz_hw_cafeteria.Date__raw,
      us_oz_hw_cafeteria.Table,
      us_oz_hw_cafeteria.file_id,
      us_oz_hw_cafeteria.is_deleted]
    sorts: [us_oz_hw_cafeteria.Date__raw]
    note_display: hover
    note_text: "People in Oz. This file contains information about people's cafeteria usage, including the date and table they used."
    listen: 
      View Type: us_oz_hw_people.view_type
      US_OZ_HG_ID: us_oz_hunger_games_people.id
      US_OZ_HW_PERSON_ID: us_oz_hw_people.ID
      US_OZ_LOTR_ID: us_oz_lotr_fellowship.ID
    row: 18
    col: 0
    width: 24
    height: 6

  - name: lotr_roles
    title: lotr_roles
    explore: us_oz_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_oz_lotr_roles.primary_key,
      us_oz_lotr_roles.ID,
      us_oz_lotr_roles.Alias,
      us_oz_lotr_roles.Role,
      us_oz_lotr_roles.file_id,
      us_oz_lotr_roles.is_deleted]
    sorts: [us_oz_lotr_roles.ID]
    note_display: hover
    note_text: "Contains role information about members of the Fellowship of the Ring."
    listen: 
      View Type: us_oz_hw_people.view_type
      US_OZ_HG_ID: us_oz_hunger_games_people.id
      US_OZ_HW_PERSON_ID: us_oz_hw_people.ID
      US_OZ_LOTR_ID: us_oz_lotr_fellowship.ID
    row: 24
    col: 0
    width: 24
    height: 6

  - name: lotr_demographics
    title: lotr_demographics
    explore: us_oz_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_oz_lotr_demographics.primary_key,
      us_oz_lotr_demographics.ID,
      us_oz_lotr_demographics.Race,
      us_oz_lotr_demographics.file_id,
      us_oz_lotr_demographics.is_deleted]
    sorts: [us_oz_lotr_demographics.ID]
    note_display: hover
    note_text: "Contains demographic information about members of the Fellowship of the Ring."
    listen: 
      View Type: us_oz_hw_people.view_type
      US_OZ_HG_ID: us_oz_hunger_games_people.id
      US_OZ_HW_PERSON_ID: us_oz_hw_people.ID
      US_OZ_LOTR_ID: us_oz_lotr_fellowship.ID
    row: 30
    col: 0
    width: 24
    height: 6

  - name: hunger_games_background
    title: hunger_games_background
    explore: us_oz_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_oz_hunger_games_background.primary_key,
      us_oz_hunger_games_background.id,
      us_oz_hunger_games_background.district,
      us_oz_hunger_games_background.skill,
      us_oz_hunger_games_background.file_id,
      us_oz_hunger_games_background.is_deleted]
    sorts: [us_oz_hunger_games_background.id]
    note_display: hover
    note_text: "Background information about each person competing in the hunger games. Each row  describes a person."
    listen: 
      View Type: us_oz_hw_people.view_type
      US_OZ_HG_ID: us_oz_hunger_games_people.id
      US_OZ_HW_PERSON_ID: us_oz_hw_people.ID
      US_OZ_LOTR_ID: us_oz_lotr_fellowship.ID
    row: 36
    col: 0
    width: 24
    height: 6

  - name: hunger_games_periods
    title: hunger_games_periods
    explore: us_oz_raw_data
    model: "@{model_name}"
    type: looker_grid
    fields: [us_oz_hunger_games_periods.primary_key,
      us_oz_hunger_games_periods.entry_id,
      us_oz_hunger_games_periods.id,
      us_oz_hunger_games_periods.games_year,
      us_oz_hunger_games_periods.start_date__raw,
      us_oz_hunger_games_periods.end_date__raw,
      us_oz_hunger_games_periods.file_id,
      us_oz_hunger_games_periods.is_deleted]
    sorts: [us_oz_hunger_games_periods.start_date__raw]
    note_display: hover
    note_text: "Entry information about people's participating in the hunger games. Each row describes a unqiue time a person was in the games."
    listen: 
      View Type: us_oz_hw_people.view_type
      US_OZ_HG_ID: us_oz_hunger_games_people.id
      US_OZ_HW_PERSON_ID: us_oz_hw_people.ID
      US_OZ_LOTR_ID: us_oz_lotr_fellowship.ID
    row: 42
    col: 0
    width: 24
    height: 6

