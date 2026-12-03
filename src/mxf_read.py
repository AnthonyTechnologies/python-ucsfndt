from pathlib import Path
import ffmpeg

dir_path = Path("/Users/anthonyfong/Documents/Neuralynx")
mxf_filename = dir_path.joinpath("__SDI - 2_2025-09-03_14-11-26.048.mxf")
output_audio_filename = dir_path.joinpath('extracted_audio.wav')

ffmpeg.input(mxf_filename.as_posix()).output(output_audio_filename.as_posix()).run()
print(f"Audio extracted successfully to {output_audio_filename}")

