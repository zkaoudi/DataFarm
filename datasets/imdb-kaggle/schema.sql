-- The IMDb dataset (Kaggle) used in the experiments of the original DataFarm paper:
-- F. Ventura, Z. Kaoudi, J.-A. Quiane-Ruiz, V. Markl. Expand your Training Limits! Generating Training Data
-- for ML-based Data Management. SIGMOD 2021.
-- Five tables of the IMDb dump, preprocessed into ';'-separated files without header (see README.md).

CREATE TABLE name_basics (
    nconst TEXT NOT NULL,
    primaryName TEXT,
    birthYear INTEGER,
    deathYear INTEGER,
    primaryProfession TEXT,
    knownForTitles TEXT,
    PRIMARY KEY (nconst)
);

CREATE TABLE title_basics (
    titleId TEXT NOT NULL,
    titleType TEXT,
    primaryTitle TEXT,
    originalTitle TEXT,
    isAdult TEXT,
    startYear INTEGER,
    endYear INTEGER,
    runtimeMinutes INTEGER,
    genres TEXT,
    PRIMARY KEY (titleId)
);

CREATE TABLE title_akas (
    titleId TEXT NOT NULL,
    ordering INTEGER NOT NULL,
    title TEXT,
    region TEXT,
    language TEXT,
    types TEXT,
    attributes TEXT,
    isOriginalTitle TEXT,
    PRIMARY KEY (titleId, ordering),
    FOREIGN KEY (titleId) REFERENCES title_basics (titleId)
);

CREATE TABLE title_principals (
    titleId TEXT NOT NULL,
    ordering INTEGER NOT NULL,
    nconst TEXT,
    category TEXT,
    job TEXT,
    characters TEXT,
    PRIMARY KEY (titleId, ordering),
    FOREIGN KEY (titleId) REFERENCES title_basics (titleId),
    FOREIGN KEY (nconst) REFERENCES name_basics (nconst)
);

CREATE TABLE title_ratings (
    titleId TEXT NOT NULL,
    averageRating REAL,
    numVotes INTEGER,
    PRIMARY KEY (titleId),
    FOREIGN KEY (titleId) REFERENCES title_basics (titleId)
);
