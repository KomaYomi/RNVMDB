subdir = src/gausskernel/storage/nvmdb/common
top_builddir = ../../../../../

include $(top_builddir)/src/Makefile.global
include $(top_builddir)/src/gausskernel/common.mk
include ../Makefile.local

# 找到src下所有cpp文件
SRC_DIRS = $(shell pwd)

# OBJ_DIR
OBJ_DIR = ./obj

LDFLAGS += $(CFLAGS)

CPPS := $(foreach dir, $(SRC_DIRS)/src, $(wildcard $(dir)/*.cpp))
OBJS := $(CPPS)
OBJS := $(patsubst %.cpp, $(OBJ_DIR)/%.o, $(OBJS))
DEPS := $(OBJS:.o=.d)

.PHONY: FORCE all

all: objfiles

FORCE:

$(OBJS): | buildrepo

objfiles: objfiles.txt
objfiles.txt: Makefile $(OBJS)

$(OBJ_DIR)/%.o: %.cpp
	$(COMPILE.cpp) -MMD -MP -MF"$(patsubst %.o,%.d,$@)" -MT"$@" -o $@ $<

.PHONY: clean

clean:
	@rm -rf $(OBJ_DIR) objfiles.txt

buildrepo:
	@$(call make-repo)

.PHONY: show
show:
	@echo "enable_cassert=${enable_cassert}"
	@echo
	@echo "CC_VERSION=${CC_VERSION}"
	@echo
	@echo "CC=${CC}"
	@echo
	@echo "SRC_DIRS=${SRC_DIRS}"
	@echo
	@echo "CPPFLAGS=${CPPFLAGS}"
	@echo
	@echo "CXXFLAGS=${CXXFLAGS}"
	@echo
	@echo "CFLAGS=${CFLAGS}"
	@echo
	@echo "LDFLAGS=${LDFLAGS}"
	@echo
	@echo "CPPS=${CPPS}"
	@echo
	@echo "OBJS=${OBJS}"

# Optionally include dependencies files
ifneq ($(MAKECMDGOALS),clean)
-include $(DEPS)
endif

define make-repo
   mkdir -p $(OBJ_DIR); \
   mkdir -p $(BIN_DIR); \
   for dir in $(SRC_DIRS); \
   do \
	mkdir -p $(OBJ_DIR)/$$dir; \
   done
endef
