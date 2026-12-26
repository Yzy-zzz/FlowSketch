add_library(flowsketch_stats STATIC
    flowsketch_stats.cpp flowsketch_sketch.cpp flowsketch_report.cpp flowsketch_window.cpp)
set_target_properties(flowsketch_stats PROPERTIES POSITION_INDEPENDENT_CODE ON)
target_include_directories(flowsketch_stats PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
set(ds "${PROJECT_SOURCE_DIR}/third_party/datasketches")
target_include_directories(flowsketch_stats SYSTEM PUBLIC
    ${ds}/common/include ${ds}/fi/include ${ds}/hll/include)

add_library(flowsketch SHARED flowsketch.cpp flowsketch_sni.cpp flowsketch_http.cpp
    flowsketch_config.cpp flowsketch_maat.cpp)
target_include_directories(flowsketch SYSTEM PRIVATE /opt/MESA/include /opt/MESA/include/MESA)
target_link_libraries(flowsketch PRIVATE flowsketch_stats MESA_handle_logger MESA_prof_load maatframe cjson pthread)
set_target_properties(flowsketch PROPERTIES PREFIX "" CXX_VISIBILITY_PRESET hidden VISIBILITY_INLINES_HIDDEN YES)
set_target_properties(flowsketch_stats PROPERTIES CXX_VISIBILITY_PRESET hidden VISIBILITY_INLINES_HIDDEN YES)

install(TARGETS flowsketch LIBRARY DESTINATION plug/business/flowsketch)
install(FILES ../bin/flowsketch.inf DESTINATION plug/business/flowsketch)
install(FILES ../bin/flowsketch.conf ../bin/policies.json ../bin/tableinfo.conf DESTINATION flowsketch_conf)

# Keep the same state specification bytes for the producer and Java checks.
set(wire_dir "${PROJECT_SOURCE_DIR}/wire")
set(registry "${CMAKE_CURRENT_BINARY_DIR}/wire_states.inc")
add_custom_command(OUTPUT ${registry}
    COMMAND python -B ${wire_dir}/registry.py ${wire_dir}/states.tsv ${registry}
    DEPENDS ${wire_dir}/registry.py ${wire_dir}/states.tsv VERBATIM)
target_sources(flowsketch_stats PRIVATE flowsketch_wire.cpp flowsketch_kafka.cpp ${registry})
target_include_directories(flowsketch_stats PRIVATE ${CMAKE_CURRENT_BINARY_DIR})
target_include_directories(flowsketch_stats SYSTEM PRIVATE /opt/MESA/include/MESA)
target_link_libraries(flowsketch_stats PUBLIC /opt/MESA/lib/librdkafka.so pthread)
if(BUILD_TESTING)
    add_executable(wire_isolated ../wire/isolated.cpp)
    add_executable(wire_sender ../wire/sender_test.cpp)
    target_include_directories(wire_sender SYSTEM PRIVATE /opt/MESA/include/MESA)
    target_link_libraries(wire_sender PRIVATE flowsketch_stats)
    target_compile_options(wire_sender PRIVATE -UNDEBUG)
    foreach(tool fixture merge)
        add_executable(wire_${tool} ${wire_dir}/${tool}.cpp)
        target_link_libraries(wire_${tool} PRIVATE flowsketch_stats pthread)
        target_compile_options(wire_${tool} PRIVATE -UNDEBUG)
    endforeach()
endif()
if(BUILD_TESTING)
    add_test(NAME wire_three_nodes COMMAND python -B wire/three.py ${CMAKE_BINARY_DIR})
    set_tests_properties(wire_three_nodes PROPERTIES WORKING_DIRECTORY "${PROJECT_SOURCE_DIR}")
endif()
