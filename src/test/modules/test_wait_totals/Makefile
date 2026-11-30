# src/test/modules/test_wait_totals/Makefile

MODULE_big = test_wait_totals
OBJS = \
	$(WIN32RES) \
	test_wait_totals.o
PGFILEDESC = "test_wait_totals - producer of wait events for consumer tests"

EXTENSION = test_wait_totals
DATA = test_wait_totals--1.0.sql

REGRESS = test_wait_totals test_wait_totals_consumer

# test_wait_totals_consumer checks that the emitted waits reach a consumer of
# the local wait event buffer, using the test_wait_timing module.
EXTRA_INSTALL = src/test/modules/test_wait_timing

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = src/test/modules/test_wait_totals
top_builddir = ../../../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif
