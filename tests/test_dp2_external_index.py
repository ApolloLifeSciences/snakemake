import os
import re
import unittest
from dp2_external_index import DP2ExternalIndex


def regex_from_filepattern(pattern):
    pieces = []
    pos = 0
    for token in re.finditer(r"\{([A-Za-z_]\w*)(?:,([^{}]*))?\}", pattern):
        pieces.append(re.escape(pattern[pos:token.start()]))
        name, constraint = token.groups()
        pieces.append(f"(?P<{name}>{constraint or '.+'})")
        pos = token.end()
    pieces.append(re.escape(pattern[pos:]))
    return ''.join(pieces) + '$'


class IndexTests(unittest.TestCase):
    def setup(self):
        base = os.path.abspath('test-inputs')
        src = os.path.join(base, 'raw', r'sim_{mode,[BCD]}{cycle,\d+}_CH{channel,\d+}.ome.tiff')
        norm = os.path.join(base, 'tmp', '{machine}_{slideid}_W{sample}_R{roi}_T{tile}_{workflow}_{mode}{cycle}_CH{channel}_E{exposure}.tiff')
        paths = [os.path.join(base, 'tmp', f'CD7_S0001_W01_R01_T0001_TIA_C{cycle:02d}_CH{channel:02d}_E0000.tiff') for cycle in range(1,9) for channel in (1,2)]
        paths.append(os.path.join(base, 'tmp', 'CD7_S0001_W01_R01_T0001_TIA_C01_CH03_E0000.tiff'))
        sources = {p: {'source_pattern':src,'normalized_pattern':norm} for p in paths}
        return base,src,norm,paths,sources

    def test_all_17_sources(self):
        base,src,norm,paths,sources=self.setup()
        matcher=DP2ExternalIndex(sources,paths,regex_from_filepattern)
        for cycle in range(1,9):
            for ch in [1,2]+([3] if cycle==1 else []):
                raw=os.path.join(base,'raw',f'sim_C{cycle:02d}_CH{ch:02d}.ome.tiff')
                expected=os.path.join(base,'tmp',f'CD7_S0001_W01_R01_T0001_TIA_C{cycle:02d}_CH{ch:02d}_E0000.tiff')
                self.assertEqual(matcher.resolve(raw),expected)
        self.assertIsNone(matcher.resolve(os.path.join(base,'raw','sim_C09_CH01.ome.tiff')))

    def test_timestamp(self):
        base,src,norm,paths,sources=self.setup()
        src=src.replace('.ome.tiff','_{timestamp}.ome.tiff')
        sources={path: {'source_pattern':src, 'normalized_pattern':norm} for path in paths}
        matcher=DP2ExternalIndex(sources,paths,regex_from_filepattern)
        self.assertEqual(matcher.resolve(os.path.join(base,'raw','sim_C01_CH03_20261216T200102.ome.tiff')),paths[-1])

    def test_ambiguity_fails_at_initialization(self):
        base,src,norm,paths,sources=self.setup()
        duplicate=os.path.join(base,'tmp','CD7_S0001_W02_R01_T0001_TIA_C01_CH01_E0000.tiff')
        sources[duplicate]={'source_pattern':src,'normalized_pattern':norm}
        with self.assertRaisesRegex(ValueError,'Ambiguous'):
            DP2ExternalIndex(sources,[*paths,duplicate],regex_from_filepattern)

    def test_mode_cycle_constraints_propagated(self):
        base,src,norm,paths,sources=self.setup()
        matcher=DP2ExternalIndex(sources,paths,regex_from_filepattern)
        self.assertIsNone(matcher.resolve(os.path.join(base, 'raw', 'sim_X01_CH01.ome.tiff')))
        self.assertIsNone(matcher.resolve(os.path.join(base, 'raw', 'sim_Cbad_CH01.ome.tiff')))

if __name__ == '__main__': unittest.main()
