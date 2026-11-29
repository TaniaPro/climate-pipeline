--
-- PostgreSQL database dump
--

\restrict VonbKhV7kbj0RLLtSsjz8IDp2baDLDuOVxVOEF9OFW6WFUxU2vJ5RJDaakwBzJQ

-- Dumped from database version 16.14 (Homebrew)
-- Dumped by pg_dump version 16.14 (Homebrew)

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

--
-- Name: meta; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA meta;


--
-- Name: raw; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA raw;


SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: countries; Type: TABLE; Schema: raw; Owner: -
--

CREATE TABLE raw.countries (
    fips_code text NOT NULL,
    country_name text
);


--
-- Name: stations; Type: TABLE; Schema: raw; Owner: -
--

CREATE TABLE raw.stations (
    station_id text NOT NULL,
    latitude text,
    longitude text,
    elevation text,
    state text,
    name text,
    loaded_at timestamp with time zone DEFAULT now()
);


--
-- Name: observations; Type: TABLE; Schema: raw; Owner: -
--

CREATE TABLE raw.observations (
    station_id text,
    obs_date text,
    element text,
    value text,
    m_flag text,
    q_flag text,
    s_flag text,
    obs_time text,
    source_file text,
    loaded_at timestamp with time zone DEFAULT now()
);


--
-- Name: _load_manifest; Type: TABLE; Schema: meta; Owner: -
--

CREATE TABLE meta._load_manifest (
    station_id text NOT NULL,
    status text,
    error text,
    row_count integer,
    updated_at timestamp with time zone DEFAULT now()
);


--
-- Name: _run_history; Type: TABLE; Schema: meta; Owner: -
--

CREATE TABLE meta._run_history (
    run_date date NOT NULL,
    stations_updated integer NOT NULL,
    total_rows bigint NOT NULL,
    zero_row_stations integer NOT NULL,
    failed_stations integer NOT NULL,
    recorded_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: _load_manifest _load_manifest_pkey; Type: CONSTRAINT; Schema: meta; Owner: -
--

ALTER TABLE ONLY meta._load_manifest
    ADD CONSTRAINT _load_manifest_pkey PRIMARY KEY (station_id);


--
-- Name: _run_history _run_history_pkey; Type: CONSTRAINT; Schema: meta; Owner: -
--

ALTER TABLE ONLY meta._run_history
    ADD CONSTRAINT _run_history_pkey PRIMARY KEY (run_date);


--
-- Name: countries countries_pkey; Type: CONSTRAINT; Schema: raw; Owner: -
--

ALTER TABLE ONLY raw.countries
    ADD CONSTRAINT countries_pkey PRIMARY KEY (fips_code);


--
-- Name: observations observations_unique; Type: CONSTRAINT; Schema: raw; Owner: -
--

ALTER TABLE ONLY raw.observations
    ADD CONSTRAINT observations_unique UNIQUE (station_id, obs_date, element);


--
-- Name: stations stations_pkey; Type: CONSTRAINT; Schema: raw; Owner: -
--

ALTER TABLE ONLY raw.stations
    ADD CONSTRAINT stations_pkey PRIMARY KEY (station_id);


--
-- PostgreSQL database dump complete
--

\unrestrict VonbKhV7kbj0RLLtSsjz8IDp2baDLDuOVxVOEF9OFW6WFUxU2vJ5RJDaakwBzJQ

