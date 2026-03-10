subdir = src/gausskernel/storage/nvmdb/dbcore
top_builddir = ../../../../../

include $(top_builddir)/src/Makefile.global
include $(top_builddir)/src/gausskernel/common.mk
include ../Makefile.local

# 设置clwb
HAVE_CLWB = $(shell cat /proc/cpuinfo | grep clwb)
ifndef HAVE_CLWB
override CXXFLAGS += -DNO_CLWB
endif

# 找到src和meta/proto下所有cpp和cc文件
SRC_DIRS = $(shell find src ../../../../../meta/proto -type d 2> /dev/null)

# OBJ_DIR
OBJ_DIR = ./obj

LDFLAGS += $(CFLAGS)

# 查找所有的.cpp和.cc文件
CPPS := $(foreach dir, $(SRC_DIRS), $(wildcard $(dir)/*.cpp) $(wildcard $(dir)/*.cc))
OBJS := $(patsubst %.cpp, $(OBJ_DIR)/%.o, $(CPPS))
OBJS := $(patsubst %.cc, $(OBJ_DIR)/%.o, $(OBJS))
# 强制使上级的meta/proto下的 .cc 文件在 obj/_/meta/proto 下生成 .o 文件
OBJS := $(subst ../../../../../meta/proto/,_/meta/proto/, $(OBJS))
DEPS := $(OBJS:.o=.d)

.PHONY: FORCE all

all: objfiles

FORCE:

$(OBJS): | buildrepo

objfiles: objfiles.txt
objfiles.txt: Makefile $(OBJS)

$(OBJ_DIR)/%.o: %.cpp
	$(COMPILE.cpp) -MMD -MP -MF"$(patsubst %.o,%.d,$@)" -MT"$@" -o $@ $<

$(OBJ_DIR)/_/meta/proto/%.o: ../../../../../meta/proto/%.cc
	@mkdir -p $(dir $@)  # 确保目标目录存在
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
    if [[ ! $$dir =~ "../" ]]; then \
	 mkdir -p $(OBJ_DIR)/$$dir; \
    fi \
   done
endef
