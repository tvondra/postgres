# contrib/lindp/Makefile

MODULE_big = lindp
OBJS = \
	$(WIN32RES) \
	lindp.o \
	lindp_dp.o \
	lindp_graph.o \
	lindp_idp.o \
	lindp_ikkbz.o

PGFILEDESC = "lindp - LinDP++ join order search"

REGRESS = \
	lindp_basic \
	lindp_crossproducts \
	lindp_connectivity \
	lindp_transfer \
	lindp_adaptive \
	lindp_rerooting \
	lindp_idp \
	lindp_antijoin \
	lindp_failure \
	lindp_fail_degenerate_join \
	lindp_fail_full_outer \
	lindp_fail_goo_indirect_lateral \
	lindp_fail_indirect_lateral_phv \
	lindp_fail_join_rel_hash \
	lindp_fail_lateral \
	lindp_fail_lateral_phv_chain \
	lindp_fail_lateral_phv_commute \
	lindp_fail_lateral_phv_cycle \
	lindp_fail_lateral_phv_outer_chain \
	lindp_fail_lateral_phv_outer_join \
	lindp_fail_no_edges \
	lindp_fail_no_edges_large \
	lindp_fail_no_edges_small \
	lindp_fail_outer_joins \
	lindp_lateral \
	lindp_lateral_chain \
	lindp_lateral_joins_failure \
	lindp_lateral_nested \
	lindp_lateral_phv_outside_search \
	lindp_lateral_rigid \
	lindp_nested_outer_joins \
	lindp_outer_joins_failure \
	lindp_param_paths \
	lindp_rigid_both_ways \
	lindp_rigid_head_tail \
	lindp_rigid_split_tail \
	lindp2_ex1_outer_joins \
	lindp2_ex2_nested_outer \
	lindp2_ex3_lateral \
	lindp2_ex4_right_outer \
	lindp2_ex5_lateral_outer \
	lindp2_fail_lateral \
	lindp2_fail_nested_outer \
	lindp2_fail_outer_joins \
	lindp3_lateral_fail \
	lindp3_linearization_fail \
	subplan_targetlist_failure \
	syn_min_righthand_outer_joins

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = contrib/lindp
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif
