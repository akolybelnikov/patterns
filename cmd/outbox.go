package cmd

import (
	"github.com/akolybelnikov/patterns/internal/outbox"
	"github.com/spf13/cobra"
	"go.uber.org/zap"
)

// outboxCmd represents the outbox command
var outboxCmd = &cobra.Command{
	Use:   "outbox",
	Short: "Starts the outbox simulator",
	Long:  ``,
	Run: func(cmd *cobra.Command, args []string) {
		logger, err := zap.NewDevelopment()
		if err != nil {
			panic(err)
		}
		defer func(logger *zap.Logger) { _ = logger.Sync() }(logger)

		numPods, err := cmd.Flags().GetInt8("pods")
		if err != nil {
			panic(err)
		}

		err = outbox.New(logger, numPods).Run()
		if err != nil {
			logger.Fatal("Failed to run outbox app", zap.Error(err))
		}
	},
}

func init() {
	rootCmd.AddCommand(outboxCmd)
	outboxCmd.Flags().Int8("pods", 3, "Number of pods in the simulation; defaults to 3")
}
