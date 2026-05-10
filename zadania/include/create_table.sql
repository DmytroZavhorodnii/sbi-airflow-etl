IF OBJECT_ID('Users', 'U') IS NULL
CREATE TABLE Users (
    user_id INT NOT NULL IDENTITY(1,1) PRIMARY KEY,
    username VARCHAR(100),
    description VARCHAR(200)
);
