# Distributed under the OSI-approved BSD 3-Clause License.  See accompanying
# file Copyright.txt or https://cmake.org/licensing for details.

cmake_minimum_required(VERSION 3.5)

file(MAKE_DIRECTORY
  "/home/maciek/.espressif/v5.5.2/esp-idf/components/bootloader/subproject"
  "/home/maciek/Development/Studia/SKA/build/bootloader"
  "/home/maciek/Development/Studia/SKA/build/bootloader-prefix"
  "/home/maciek/Development/Studia/SKA/build/bootloader-prefix/tmp"
  "/home/maciek/Development/Studia/SKA/build/bootloader-prefix/src/bootloader-stamp"
  "/home/maciek/Development/Studia/SKA/build/bootloader-prefix/src"
  "/home/maciek/Development/Studia/SKA/build/bootloader-prefix/src/bootloader-stamp"
)

set(configSubDirs )
foreach(subDir IN LISTS configSubDirs)
    file(MAKE_DIRECTORY "/home/maciek/Development/Studia/SKA/build/bootloader-prefix/src/bootloader-stamp/${subDir}")
endforeach()
if(cfgdir)
  file(MAKE_DIRECTORY "/home/maciek/Development/Studia/SKA/build/bootloader-prefix/src/bootloader-stamp${cfgdir}") # cfgdir has leading slash
endif()
