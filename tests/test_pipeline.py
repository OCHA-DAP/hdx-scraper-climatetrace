import json
from datetime import datetime
from os.path import join

from hdx.utilities.compare import assert_files_same
from hdx.utilities.downloader import Download
from hdx.utilities.path import temp_dir
from hdx.utilities.retriever import Retrieve

from hdx.scraper.climatetrace.pipeline import Pipeline


class TestPipeline:
    def test_pipeline(self, configuration, fixtures_dir, input_dir, config_dir):
        with temp_dir(
            "Test_ClimateTRACE",
            delete_on_success=True,
            delete_on_failure=False,
        ) as tempdir:
            with Download(user_agent="test") as downloader:
                retriever = Retrieve(
                    downloader=downloader,
                    fallback_dir=tempdir,
                    saved_dir=input_dir,
                    temp_dir=tempdir,
                    save=False,
                    use_saved=True,
                )
                today = datetime(2026, 2, 15)
                pipeline = Pipeline(configuration, retriever, tempdir, today)
                iso3 = "AFG"
                admin_info, city_json = pipeline.get_admin_data(iso3)
                admin_data, city_data = pipeline.get_emissions_admin_data(
                    admin_info, city_json
                )
                source_data = pipeline.get_emissions_source_data(iso3)

                dataset = pipeline.generate_country_dataset(
                    iso3, admin_data, city_data, source_data
                )
                dataset.update_from_yaml(
                    path=join(config_dir, "hdx_dataset_static.yaml")
                )
                assert dataset == {
                    "name": "afg-climate-trace",
                    "title": "Afghanistan: Greenhouse Gas and Air Pollutant Emissions",
                    "dataset_date": "[2024-01-01T00:00:00 TO 2025-11-30T23:59:59]",
                    "tags": [
                        {
                            "name": "climate-weather",
                            "vocabulary_id": "b891512e-9516-4bf5-962a-7a289772a2a1",
                        },
                        {
                            "name": "environment",
                            "vocabulary_id": "b891512e-9516-4bf5-962a-7a289772a2a1",
                        },
                        {
                            "name": "points of interest-poi",
                            "vocabulary_id": "b891512e-9516-4bf5-962a-7a289772a2a1",
                        },
                    ],
                    "subnational": "1",
                    "groups": [{"name": "afg"}],
                    "license_id": "cc-by",
                    "methodology": "Other",
                    "methodology_other": "Climate TRACE identifies the most significant gaps in emissions reporting within current greenhouse gas inventories and develops models to estimate those emissions gaps. Climate TRACE emissions data is generated on a sector-by-sector basis by the relevant Climate TRACE sector lead and additional contributed organizations they collaborate with.\n\nEach Climate TRACE sector uses a methodology that is specialized and relevant to each particular sector to estimate emissions. The most common method is using computer vision models to combine one predictor variable (such as satellite imagery) and one high-quality source of ground truth data (such as verified, calibrated sensors located at individual facilities). Computer vision models are a form of artificial intelligence that, unlike generative AI, is relatively easy to verify and not prone to hallucination. In addition, Climate TRACE also uses a number of other statistical approaches such as disaggregating total production within a country to all the facilities, and modeling emissions using IPCC National GHG Inventory Guidelines.\n\nWe’ve published detailed documentation on our methodologies, peer reviewed research that underlies those methodologies, and the key datasets and assumptions for the Climate TRACE inventory. You can find those on our data downloads page at https://climatetrace.org/data.\n",
                    "caveats": "See methodology documents for sector specific caveats",
                    "dataset_source": "Climate TRACE",
                    "package_creator": "HDX Data Systems Team",
                    "private": False,
                    "maintainer": "8c24c8ce-f313-4020-bda6-00ae42b2aef1",
                    "owner_org": "climate-trace",
                    "data_update_frequency": 30,
                    "notes": "Climate TRACE is a non-profit coalition of organizations building a timely, open, and accessible inventory of exactly where greenhouse gas emissions are coming from. Climate TRACE estimates greenhouse gas (GHG) and air pollutant emissions for over 2.7 million sources (from over 744 million assets), and every single country globally.\n\nThe Climate TRACE emissions inventory includes:\n- Annual country-level emissions by sub-sector and by gas beginning in 2015\n- Monthly source-level emissions by sub-sector and gas beginning in 2021 and confidence\n- Emissions source ownership where and when available.\n",
                }
                data_dictionaries = {
                    dict_type: json.dumps(columns, separators=(",", ":"))
                    for dict_type, columns in configuration["data_dictionary"].items()
                }
                resources = dataset.get_resources()
                assert resources == [
                    {
                        "name": "afg_ch4_admin_0_1.csv",
                        "description": "Afghanistan methane emissions over the past 2 years at the admin 0 and 1 level.",
                        "format": "csv",
                        "hdx_data_dictionary": data_dictionaries["admin"],
                    },
                    {
                        "name": "afg_co2e_20yr_admin_0_1.csv",
                        "description": "Afghanistan carbon dioxide equivalent (CO2e) on a 20-year time horizon emissions over the past 2 years at the admin 0 and 1 level.",
                        "format": "csv",
                        "hdx_data_dictionary": data_dictionaries["admin"],
                    },
                    {
                        "name": "afg_ch4_city.csv",
                        "description": "Afghanistan methane emissions over the past 2 years at the city level.",
                        "format": "csv",
                        "hdx_data_dictionary": data_dictionaries["city"],
                    },
                    {
                        "name": "afg_co2e_20yr_city.csv",
                        "description": "Afghanistan carbon dioxide equivalent (CO2e) on a 20-year time horizon emissions over the past 2 years at the city level.",
                        "format": "csv",
                        "hdx_data_dictionary": data_dictionaries["city"],
                    },
                    {
                        "name": "afg_ch4_source.csv",
                        "description": "Afghanistan methane emissions over the past 2 years at the source level.",
                        "format": "csv",
                        "hdx_data_dictionary": data_dictionaries["source"],
                    },
                    {
                        "name": "afg_co2e_20yr_source.csv",
                        "description": "Afghanistan carbon dioxide equivalent (CO2e) on a 20-year time horizon emissions over the past 2 years at the source level.",
                        "format": "csv",
                        "hdx_data_dictionary": data_dictionaries["source"],
                    },
                    {
                        "name": "afg_pm2_5_source.csv",
                        "description": "Afghanistan PM2.5 emissions over the past 2 years at the source level.",
                        "format": "csv",
                        "hdx_data_dictionary": data_dictionaries["source"],
                    },
                ]

                for resource in resources:
                    file_name = resource["name"]
                    assert_files_same(
                        join(fixtures_dir, file_name),
                        join(tempdir, file_name),
                    )

    def test_time_period(self, configuration):
        def admin_row(year, month):
            return {"id": "AFG", "level": 0, "year": year, "month": month}

        def source_row(year):
            return {"id": 1, "year": year}

        def get_time_period(admin_rows, source_rows, today):
            with temp_dir(
                "Test_ClimateTRACE_time_period",
                delete_on_success=True,
                delete_on_failure=False,
            ) as tempdir:
                pipeline = Pipeline(configuration, None, tempdir, today)
                dataset = pipeline.generate_country_dataset(
                    "AFG", {"ch4": admin_rows}, {}, {"ch4": source_rows}
                )
                return dataset["dataset_date"]

        today = datetime(2026, 11, 30)
        # Source year equals last monthly year: last month of monthly data
        assert (
            get_time_period(
                [admin_row(2025, 12), admin_row(2026, 9)],
                [source_row(2025), source_row(2026)],
                today,
            )
            == "[2025-01-01T00:00:00 TO 2026-09-30T23:59:59]"
        )
        # Source year later than last monthly year: December of source year
        assert (
            get_time_period(
                [admin_row(2024, 9), admin_row(2025, 7)],
                [source_row(2025), source_row(2026)],
                datetime(2027, 3, 1),
            )
            == "[2024-09-01T00:00:00 TO 2026-12-31T23:59:59]"
        )
        # ... capped at today
        assert (
            get_time_period(
                [admin_row(2024, 9), admin_row(2025, 7)],
                [source_row(2025), source_row(2026)],
                today,
            )
            == "[2024-09-01T00:00:00 TO 2026-11-30T23:59:59]"
        )
        # No monthly data: December of latest source year
        assert (
            get_time_period([], [source_row(2024), source_row(2025)], today)
            == "[2024-01-01T00:00:00 TO 2025-12-31T23:59:59]"
        )
