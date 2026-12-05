#pragma once
#include <stdexcept>
#include <string>

class  InvalidSchemaException :  public std::runtime_error
{
public:

    InvalidSchemaException(std::string errorMsg) : std::runtime_error(errorMsg) { }
 
};