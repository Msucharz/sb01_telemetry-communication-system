# Distributed under the OSI-approved BSD 3-Clause License.  See accompanying
# file Copyright.txt or https://cmake.org/licensing for details.

cmake_minimum_required(VERSION 3.5)

file(MAKE_DIRECTORY
  "/home/maciek/.esp/esp-idf/components/bootloader/subproject"
  "/home/maciek/Development/ska-projekt-rekrutacyjny-sb01/client/tcp_client/build/bootloader"
  "/home/maciek/Development/ska-projekt-rekrutacyjny-sb01/client/tcp_client/build/bootloader-prefix"
  "/home/maciek/Development/ska-projekt-rekrutacyjny-sb01/client/tcp_client/build/bootloader-prefix/tmp"
  "/home/maciek/Development/ska-projekt-rekrutacyjny-sb01/client/tcp_client/build/bootloader-prefix/src/bootloader-stamp"
  "/home/maciek/Development/ska-projekt-rekrutacyjny-sb01/client/tcp_client/build/bootloader-prefix/src"
  "/home/maciek/Development/ska-projekt-rekrutacyjny-sb01/client/tcp_client/build/bootloader-prefix/src/bootloader-stamp"
)

set(configSubDirs )
foreach(subDir IN LISTS configSubDirs)
    file(MAKE_DIRECTORY "/home/maciek/Development/ska-projekt-rekrutacyjny-sb01/client/tcp_client/build/bootloader-prefix/src/bootloader-stamp/${subDir}")
endforeach()
if(cfgdir)
  file(MAKE_DIRECTORY "/home/maciek/Development/ska-projekt-rekrutacyjny-sb01/client/tcp_client/build/bootloader-prefix/src/bootloader-stamp${cfgdir}") # cfgdir has leading slash
endif()
