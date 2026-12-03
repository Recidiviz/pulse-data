# This file was automatically generated using a pulse-data script.
# To regenerate, see `recidiviz/tools/looker/raw_data/person_details_explore_generator.py`.

explore: us_oz_raw_data_template {
  extension: required

  view_name: us_oz_hw_people
  view_label: "us_oz_hw_people"

  description: "Data pertaining to an individual in Oz"
  group_label: "Raw State Data"
  label: "US_OZ Raw Data"
  join: us_oz_lotr_fellowship {
    sql_on: ${us_oz_hw_people.ID} = ${us_oz_lotr_fellowship.ID};;
    type: full_outer
    relationship: one_to_one
    view_label: "us_oz_lotr_fellowship"
  }

  join: us_oz_hunger_games_people {
    sql_on: ${us_oz_hw_people.ID} = ${us_oz_hunger_games_people.id};;
    type: full_outer
    relationship: one_to_one
    view_label: "us_oz_hunger_games_people"
  }

  join: us_oz_hw_cafeteria {
    sql_on: ${us_oz_hw_people.ID} = ${us_oz_hw_cafeteria.PersonID};;
    type: full_outer
    relationship: many_to_many
    view_label: "us_oz_hw_cafeteria"
  }

  join: us_oz_lotr_roles {
    sql_on: ${us_oz_lotr_fellowship.ID} = ${us_oz_lotr_roles.ID};;
    type: full_outer
    relationship: one_to_one
    view_label: "us_oz_lotr_roles"
  }

  join: us_oz_lotr_demographics {
    sql_on: ${us_oz_lotr_fellowship.ID} = ${us_oz_lotr_demographics.ID};;
    type: full_outer
    relationship: one_to_one
    view_label: "us_oz_lotr_demographics"
  }

  join: us_oz_hunger_games_background {
    sql_on: ${us_oz_hunger_games_people.id} = ${us_oz_hunger_games_background.id};;
    type: full_outer
    relationship: one_to_one
    view_label: "us_oz_hunger_games_background"
  }

  join: us_oz_hunger_games_periods {
    sql_on: ${us_oz_hunger_games_people.id} = ${us_oz_hunger_games_periods.id};;
    type: full_outer
    relationship: one_to_many
    view_label: "us_oz_hunger_games_periods"
  }

}
