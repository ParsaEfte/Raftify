#ifndef DATABASE_H
#define DATABASE_H

#include <cppconn/driver.h>
#include <cppconn/exception.h>
#include <cppconn/prepared_statement.h>
#include <string>
#include <cstdlib>
#include <stdexcept>

class Database {
private:
    sql::Driver* driver;
    sql::Connection* con;
    static std::string required(const char* name) {
        const char* value = std::getenv(name);
        if (!value || !*value) throw std::runtime_error("Legacy database configuration missing");
        return value;
    }
    const std::string server = required("LEGACY_DB_SERVER");
    const std::string username = required("LEGACY_DB_USER");
    const std::string password = required("LEGACY_DB_PASSWORD");
    const std::string database = "SecureDB";
    const std::string publicKey = "PublicDB";

public:
    Database(const std::string& type);
    ~Database();
    bool storeKey(const std::string& key, int& id, std::string typekey);
    std::string getKeyById(int id, std::string typekey);
};

#endif // DATABASE_H
