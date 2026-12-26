add_executable(stats_test stats_test.cpp)
target_link_libraries(stats_test PRIVATE flowsketch_stats pthread)
target_compile_options(stats_test PRIVATE -UNDEBUG)
add_test(NAME stats_test COMMAND stats_test)
add_executable(window_test window_test.cpp)
target_link_libraries(window_test PRIVATE flowsketch_stats pthread)
target_compile_options(window_test PRIVATE -UNDEBUG)
add_test(NAME window_test COMMAND window_test)

add_executable(config_test config_test.cpp ../src/flowsketch_config.cpp)
target_include_directories(config_test SYSTEM PRIVATE /opt/MESA/include /opt/MESA/include/MESA)
target_link_libraries(config_test PRIVATE flowsketch_stats MESA_prof_load cjson)
target_compile_options(config_test PRIVATE -UNDEBUG)
add_test(NAME config_test COMMAND config_test
    "${PROJECT_SOURCE_DIR}/bin/flowsketch.conf" "${PROJECT_SOURCE_DIR}/bin/policies.json")

add_executable(sni_test sni_test.cpp ../src/flowsketch_sni.cpp ../src/flowsketch_http.cpp)
target_include_directories(sni_test SYSTEM PRIVATE /opt/MESA/include /opt/MESA/include/MESA)
target_link_libraries(sni_test PRIVATE flowsketch_stats)
target_compile_options(sni_test PRIVATE -UNDEBUG)
add_test(NAME sni_test COMMAND sni_test)

# Explicit offline benchmark. Run in a fresh directory, then use check_sni_accuracy.py.
add_executable(sni_accuracy EXCLUDE_FROM_ALL sni_accuracy.cpp)
target_link_libraries(sni_accuracy PRIVATE flowsketch_stats pthread)
