#!/usr/bin/env python

# This workflow generates full MC events from generator through CAF stage

import sys
import functools
import pathlib
import itertools

from sbn_parsl.workflow import (
    StageType,
    Stage,
    Workflow,
    LArSoftExecutor,
    DefaultStageTypes,
)
from sbn_parsl.templates import CMD_TEMPLATE_CONTAINER
from sbn_parsl.experiments.sbnd import data_runfunc_sbnd
from sbn_parsl.app import entry_point
from sbn_parsl.metadata import MetadataGenerator


from sbn_parsl.config import Config


class CAFFromGenExecutor(LArSoftExecutor):
    """Execute a Gen -> G4 -> Detsim -> Reco1 -> Reco2 workflow from user settings."""

    def __init__(self, cfg: Config):
        super().__init__(cfg)
        self.meta = None
        if cfg.larsoft.metadata.exe:
            self.meta = MetadataGenerator(cfg, self.fcls, defer_check=True)

        wf_dict = cfg.workflow.extra
        self.reco1_path = wf_dict.get("reco1_path", ".")
        self.file_list = []
        with open(wf_dict["file_list"], 'r') as f:
            for line in f.readlines():
                self.file_list.append(line.strip())


        self.stage_order = [StageType.from_str(key) for key in self.fcls.keys()]
        self.subruns_per_caf = cfg.workflow.subruns_per_caf
        self.runfunc = functools.partial(
            data_runfunc_sbnd,
            label='Respin_10',
            executor=self,
            template=CMD_TEMPLATE_CONTAINER,
            meta=self.meta,
        )

    def file_generator(self):
        if isinstance(self.reco1_path, str):
            p = pathlib.Path(self.reco1_path)
            path_generators = [p.rglob("reco1*.root")]
        else:
            path_generators = [pathlib.Path(p).rglob("reco1*.root") for p in self.reco1_path]
        generator = itertools.chain(*path_generators)
        for f in generator:
            if f.name not in self.file_list:
                continue
            yield f


    def setup_single_workflow(self, iteration: int, file_slice=None, last_file=None):
        workflow = Workflow(self.stage_order, default_fcls=self.fcls)
        s = Stage(DefaultStageTypes.CAF)
        s.runfunc = self.runfunc
        s.run_dir = self.get_caf_dir(iteration)
        workflow.add_final_stage(s)

        for i in range(self.subruns_per_caf):
            inst = iteration * self.subruns_per_caf + i

            s_reco2 = Stage(DefaultStageTypes.RECO2)
            s_reco2.runfunc = self.runfunc
            s_reco2.run_dir = self.get_run_dir(inst)
            s_reco2.combine = True
            for f in file_slice:
                s_reco2.add_input_file(f)

            s.add_parents(s_reco2)

        return workflow


if __name__ == "__main__":
    entry_point(sys.argv, CAFFromGenExecutor)
